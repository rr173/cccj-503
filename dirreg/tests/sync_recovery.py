#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
sync_recovery.py —— 订阅式持续同步层的跨进程 / 崩溃 / WAL 端到端测试。

全部通过 dirreg_sync_cli 子命令驱动；每次 CLI 调用都是一个全新进程
（重新打开同一个 LevelDB），因此分页读取、Ack 进度、订阅状态与同步
提交日志的持久性都经过真实的“进程退出/重开”验证。

用例：
  A. 跨进程全量分页（字节序、每页上限、未确认页重读一致）+ 订阅创建后
     的全部增量语义（同值重写、删除、导入整批一条记录、首次撤回含空
     变更记录、重复撤回不产生记录），逐记录对照期望模型，最后用
     dirreg_cli 校验源目录最终状态。
  B. Ack 事务持久化后注入 _exit(137)（应答丢失/进程故障）：重开后进度
     已推进、下一页不重复交付；旧 token 重复确认返回 duplicate 且不跳过；
     未交付位置的 Ack 被拒绝。
  C. 同步库 WAL 尾部追加垃圾与伪造残缺记录后重开：库可打开、订阅可列出、
     新写入与新订阅正常。
  D. 长驱动进程 drive（边读边应用到下游副本并 Ack）被随机 SIGKILL 多轮，
     每轮凭原订阅 ID 续跑；最终 drive 到 idle，verify-replica 逐键逐值
     证明下游副本与源目录一致，再次 drive 为 0 页。

仅使用标准库；以 `python3 -I tests/sync_recovery.py` 运行。
"""

import base64
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
DIRREG_DIR = HERE.parent
SYNC_CLI = DIRREG_DIR / "dirreg_sync_cli"
CLI = DIRREG_DIR / "dirreg_cli"

FAILURES = []
CHECKS = 0


def check(cond, msg):
    global CHECKS
    CHECKS += 1
    if not cond:
        FAILURES.append(msg)
        print(f"  FAIL: {msg}", file=sys.stderr)


def run(cmd, env=None, timeout=300, check_rc=None):
    p = subprocess.run(
        [str(c) for c in cmd],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        timeout=timeout,
    )
    out = p.stdout.decode("utf-8", "replace")
    err = p.stderr.decode("utf-8", "replace")
    if check_rc is not None and p.returncode != check_rc:
        raise AssertionError(
            f"command {cmd} returned {p.returncode}, expected {check_rc}\n"
            f"stdout={out}\nstderr={err}"
        )
    return p.returncode, out, err


def ensure_binaries():
    for binpath in (SYNC_CLI, CLI):
        if not binpath.exists():
            print(f"building {binpath.name} ...")
            rc, out, err = run(["make", "-C", str(DIRREG_DIR), binpath.name],
                              timeout=600)
            if rc != 0:
                print(out)
                print(err, file=sys.stderr)
                raise SystemExit("failed to build dirreg binaries")


PAGE_RE = re.compile(r"^PAGE (.*)$", re.MULTILINE)


def read_page(db, sub):
    """Invoke sub-read in a fresh process; return (rc, page_dict)."""
    rc, out, err = run([SYNC_CLI, db, "sub-read", sub])
    page = {"changes": [], "raw": out, "err": err, "rc": rc}
    m = PAGE_RE.search(out)
    if m:
        for tok in m.group(1).split():
            if "=" in tok:
                k, v = tok.split("=", 1)
                page[k] = v
    for line in out.splitlines():
        if line.startswith("CHANGE "):
            parts = line.split(" ")
            op = parts[1] if len(parts) > 1 else "?"
            kb = parts[2] if len(parts) > 2 else ""
            vb = parts[3] if len(parts) > 3 else ""
            try:
                key = base64.b64decode(kb)
            except Exception:
                key = kb.encode()
            try:
                val = base64.b64decode(vb) if vb else b""
            except Exception:
                val = vb.encode()
            page["changes"].append((op, key, val))
    return rc, page


def ack(db, sub, token, env=None, check_rc=None):
    return run([SYNC_CLI, db, "sub-ack", sub, token], env=env,
               check_rc=check_rc)


def progress(db, sub):
    rc, out, err = run([SYNC_CLI, db, "sub-progress", sub])
    p = {}
    for tok in out.split():
        if "=" in tok:
            k, v = tok.split("=", 1)
            p[k] = v
    return rc, p, out, err


def drain_to_idle(db, sub):
    """Fresh-process stop-and-wait loop until idle; return list of pages."""
    pages = []
    for _ in range(100000):
        rc, p = read_page(db, sub)
        check(rc == 0 and "kind" in p, f"drain read failed: rc={rc} {p.get('err','')}")
        if "kind" not in p:
            break
        pages.append(p)
        if p["kind"] == "idle":
            break
        rc2, out2, err2 = ack(db, sub, p["token"])
        check(rc2 == 0 and "ACK_OK" in out2,
              f"drain ack failed token={p['token']}: {err2}")
    return pages


def cli_get(db, key):
    rc, out, err = run([CLI, db, "get", key])
    return rc, out, err


def case_a_stream_semantics(root):
    print("[A] cross-process full pagination + incremental commit semantics")
    db = root / "db_a"
    # 订阅前已有 5 个键（每次 put 都是独立进程、独立已确认提交 seq1..5）。
    for i in range(5):
        rc, out, err = run([SYNC_CLI, db, "put", f"k{i}", f"v{i}"])
        check(rc == 0, f"A seed put k{i} failed: {err}")

    rc, out, err = run([SYNC_CLI, db, "sub-create", "2", "PY-A"])
    check(rc == 0 and "SUB_ID=PY-A" in out, f"A create failed: {out} {err}")

    # 第 0 页：跨两次进程读取必须完全一致（未确认页可重读）。
    rc0, p0 = read_page(db, "PY-A")
    check(rc0 == 0 and p0.get("kind") == "full", f"A p0 read: {p0.get('err')}")
    check(p0.get("ordinal") == "0" and p0.get("token") == "v1:F:0",
          f"A p0 identity: {p0.get('ordinal')} {p0.get('token')}")
    check(p0["changes"] == [("put", b"k0", b"v0"), ("put", b"k1", b"v1")],
          f"A p0 content: {p0['changes']}")
    _, p0b = read_page(db, "PY-A")
    check(p0b.get("token") == p0.get("token") and p0b["changes"] == p0["changes"],
          "A unacked page re-read differs across processes")
    rc, out, err = ack(db, "PY-A", "v1:F:0")
    check(rc == 0 and "ack_count=1 duplicate=0" in out, f"A ack p0: {out} {err}")

    # 第 1 页 [k2,k3]、第 2 页 [k4]、结束标识。
    rc, p1 = read_page(db, "PY-A")
    check(p1.get("ordinal") == "1" and p1["changes"] ==
          [("put", b"k2", b"v2"), ("put", b"k3", b"v3")],
          f"A p1: {p1['changes']}")
    ack(db, "PY-A", p1["token"])
    rc, p2 = read_page(db, "PY-A")
    check(p2.get("ordinal") == "2" and p2["changes"] ==
          [("put", b"k4", b"v4")], f"A p2: {p2['changes']}")
    ack(db, "PY-A", p2["token"])
    rc, pe = read_page(db, "PY-A")
    check(pe.get("kind") == "end" and pe.get("ordinal") == "3" and
          pe.get("token") == "v1:E:3", f"A marker: {pe}")
    _, pe2 = read_page(db, "PY-A")
    check(pe2.get("token") == pe.get("token"), "A marker re-read unstable")
    ack(db, "PY-A", pe["token"])
    _, pi = read_page(db, "PY-A")
    check(pi.get("kind") == "idle" and pi.get("latest") == "5",
          f"A idle after full: {pi}")

    # 订阅创建后的源端变更（全部经 sync CLI，产生日志提交）。
    run([SYNC_CLI, db, "put", "k0", "NEW0"])          # seq6
    run([SYNC_CLI, db, "put", "k9", "NEW9"])          # seq7
    run([SYNC_CLI, db, "erase", "k1"])                # seq8
    spec = root / "batch_b1.tsv"
    spec.write_bytes(b"PUT\tk2\tbatch2\nPUT\tkb1\tbv1\nDEL\tk3\n")
    rc, out, err = run([SYNC_CLI, db, "import", "PY-B1", spec])
    check(rc == 0 and "IMPORT_OK" in out, f"A import B1: {out} {err}")  # seq9
    rc, out, err = run([SYNC_CLI, db, "rollback", "PY-B1"])            # seq10
    check(rc == 0 and "restored=3 preserved=0" in out,
          f"A rollback B1: {out} {err}")
    rc, out, err = run([SYNC_CLI, db, "rollback", "PY-B1"])            # 重复：无记录
    check(rc == 0 and "restored=3 preserved=0" in out,
          f"A dup rollback B1: {out} {err}")
    spec2 = root / "batch_empty.tsv"
    spec2.write_bytes(b"PUT\tke1\tev1\n")
    run([SYNC_CLI, db, "import", "PY-EMPTY", spec2])   # seq11
    run([SYNC_CLI, db, "put", "ke1", "later"])         # seq12
    rc, out, err = run([SYNC_CLI, db, "rollback", "PY-EMPTY"])         # seq13 空变更
    check(rc == 0 and "restored=0 preserved=1" in out,
          f"A rollback EMPTY: {out} {err}")
    run([SYNC_CLI, db, "rollback", "PY-EMPTY"])        # 重复：无记录

    pages = drain_to_idle(db, "PY-A")
    inc = [p for p in pages if p.get("kind") == "inc"]
    idle = [p for p in pages if p.get("kind") == "idle"]
    check(len(idle) >= 1, "A no idle terminal page")
    expected = [
        ("6", [("put", b"k0", b"NEW0")]),
        ("7", [("put", b"k9", b"NEW9")]),
        ("8", [("del", b"k1", b"")]),
        ("9", [("put", b"k2", b"batch2"), ("put", b"kb1", b"bv1"),
               ("del", b"k3", b"")]),
        ("10", [("put", b"k2", b"v2"), ("del", b"kb1", b""),
                ("put", b"k3", b"v3")]),
        ("11", [("put", b"ke1", b"ev1")]),
        ("12", [("put", b"ke1", b"later")]),
        ("13", []),  # 首次撤回无恢复 -> 空变更记录仍交付
    ]
    check(len(inc) == len(expected),
          f"A incremental record count {len(inc)} != {len(expected)}: "
          f"{[(p.get('seq'), p['changes']) for p in inc]}")
    for p, (eseq, echanges) in zip(inc, expected):
        check(p.get("seq") == eseq,
              f"A seq order: got {p.get('seq')} expected {eseq}")
        check(p["changes"] == echanges,
              f"A seq {eseq} changes mismatch:\n got={p['changes']}\n"
              f" want={echanges}")
        # PY-A: base=5、全量页数 P=3；seq s 的页序号 = P + s - base = s-2。
        check(p.get("token") == f"v1:I:{int(eseq) - 2}:{eseq}",
              f"A token for seq {eseq}: {p.get('token')}")

    rc, pr, _, err = progress(db, "PY-A")
    check(rc == 0 and pr.get("caught_up") == "1" and pr.get("ack") == "12",
          f"A final progress: {pr} {err}")

    # 源目录最终状态（用不带同步钩子的原 CLI 读，验证业务语义仍然成立）。
    want_get = {"k0": b"NEW0", "k2": b"v2", "k3": b"v3", "k4": b"v4",
                "k9": b"NEW9", "ke1": b"later"}
    for k, w in want_get.items():
        rc, out, err = cli_get(db, k)
        check(rc == 0 and out.encode() == w + b"\n",
              f"A source get {k}: rc={rc} out={out!r} err={err}")
    for k in ("k1", "kb1"):
        rc, out, err = cli_get(db, k)
        check(rc != 0 and "NotFound" in err, f"A key {k} should be absent")


def case_b_ack_crash_duplicate(root):
    print("[B] ack committed then process killed (response lost); dup ack")
    db = root / "db_b"
    for i in range(3):
        run([SYNC_CLI, db, "put", f"k{i}", f"v{i}"])
    rc, out, err = run([SYNC_CLI, db, "sub-create", "2", "PY-B"])
    check(rc == 0, f"B create: {err}")

    rc, p0 = read_page(db, "PY-B")
    check(p0.get("token") == "v1:F:0" and len(p0["changes"]) == 2,
          f"B p0: {p0}")

    env = os.environ.copy()
    env["DIRREG_SYNC_CRASH_AFTER_ACK"] = "1"
    rc, out, err = ack(db, "PY-B", "v1:F:0", env=env, check_rc=137)
    check(rc == 137 and "crash-inject" in err,
          f"B injected ack crash rc={rc} err={err[-200:]}")

    # 新进程：确认已持久化。
    rc, pr, _, _ = progress(db, "PY-B")
    check(pr.get("ack") == "1", f"B ack not persisted after crash: {pr}")

    # 下一页必须是 ordinal1（page0 不再交付）。
    rc, p1 = read_page(db, "PY-B")
    check(p1.get("ordinal") == "1" and p1.get("token") == "v1:F:1" and
          p1["changes"] == [("put", b"k2", b"v2")],
          f"B after-crash next page: {p1.get('ordinal')} {p1.get('token')} "
          f"{p1['changes']}")

    # 重放旧 token：重复确认幂等，不跳过。
    rc, out, err = ack(db, "PY-B", "v1:F:0")
    check(rc == 0 and "duplicate=1" in out and "ack_count=1" in out,
          f"B duplicate ack: {out} {err}")
    # 未交付位置不能确认。
    rc, out, err = ack(db, "PY-B", "v1:F:9")
    check(rc == 1 and "undelivered" in err, f"B future ack should fail: {err}")
    # 当前页确认后继续到标识与 idle。
    ack(db, "PY-B", "v1:F:1")
    rc, pe = read_page(db, "PY-B")
    check(pe.get("kind") == "end" and pe.get("token") == "v1:E:2",
          f"B marker: {pe}")
    ack(db, "PY-B", pe["token"])
    _, pi = read_page(db, "PY-B")
    check(pi.get("kind") == "idle", f"B idle: {pi}")
    # 结束后读取被拒绝。
    run([SYNC_CLI, db, "sub-end", "PY-B"])
    rc, pended = read_page(db, "PY-B")
    check(rc != 0 and "ended" in pended.get("err", ""),
          f"B read after end should fail: rc={rc} {pended.get('err')}")


def case_c_wal_tail(root):
    print("[C] WAL tail garbage / partial record with sync subscription")
    db = root / "db_c"
    run([SYNC_CLI, db, "put", "c0", "cv0"])
    run([SYNC_CLI, db, "put", "c1", "cv1"])
    run([SYNC_CLI, db, "put", "c2", "cv2"])
    run([SYNC_CLI, db, "sub-create", "2", "PY-C"])
    rc, p = read_page(db, "PY-C")
    check(p.get("kind") == "full", f"C initial read: {p.get('err')}")
    ack(db, "PY-C", p["token"])

    logs = sorted(db.glob("*.log"), key=lambda x: x.stat().st_mtime)
    check(len(logs) >= 1, f"C no WAL in {db}")
    if logs:
        log = logs[-1]
        with open(log, "ab") as f:
            f.write(b"\xff\xfe\x00\x01sync-garbage-tail-not-record")
            f.write(bytes([0, 0, 0, 0, 0xFF, 0x0F, 0x01]))
            f.write(b"partial-payload")
            f.flush()
            os.fsync(f.fileno())

    rc, out, err = run([SYNC_CLI, db, "sub-list"])
    check(rc == 0 and "PY-C" in out, f"C list after corruption: {out} {err}")
    rc, out, err = run([SYNC_CLI, db, "put", "after-tear", "ok"])
    check(rc == 0, f"C put after torn WAL: {err}")
    rc, out, err = run([SYNC_CLI, db, "sub-create", "10", "PY-C2"])
    check(rc == 0 and "SUB_ID=PY-C2" in out, f"C create PY-C2: {out} {err}")
    rc, p2 = read_page(db, "PY-C2")
    check(rc == 0 and p2.get("kind") == "full" and p2.get("count") == "4",
          f"C PY-C2 full page: rc={rc} kind={p2.get('kind')} count={p2.get('count')} err={p2.get('err')}")
    check(("put", b"after-tear", b"ok") in p2["changes"],
          f"C new key missing from full view: {p2['changes']}")
    rc, out, err = cli_get(db, "c0")
    check(rc == 0 and out.strip() == "cv0", f"C source data after tear: {out!r} {err}")


def case_d_sigkill_drive(root):
    print("[D] SIGKILL loop during drive() with replica target, resume converge")
    rng = random.Random(20261208)
    db = root / "db_d"
    dst = root / "dst_d"
    spec = root / "seed_d.tsv"
    n = 900
    lines = []
    for i in range(n):
        pad = "p" * 96
        lines.append(f"PUT\tdkey-{i:04d}\tdval-{i:04d}-{pad}\n")
    spec.write_text("".join(lines), encoding="utf-8")
    rc, out, err = run([SYNC_CLI, db, "import", "D-SEED", spec])
    check(rc == 0 and "IMPORT_OK" in out, f"D seed import: {out} {err}")
    rc, out, err = run([SYNC_CLI, db, "sub-create", "32", "PY-D"])
    check(rc == 0, f"D create: {err}")

    kills = 0
    natural = 0
    drive_out = root / "drive_d.out"
    for it in range(8):
        with open(drive_out, "wb") as fout:
            proc = subprocess.Popen(
                [str(SYNC_CLI), str(db), "drive", "PY-D", str(dst)],
                stdout=fout, stderr=subprocess.STDOUT,
            )
            delay = rng.uniform(0.015, 0.22)
            time.sleep(delay)
            if proc.poll() is None:
                proc.kill()
                proc.wait()
                kills += 1
            else:
                proc.wait()
                natural += 1
    print(f"    drive rounds: killed={kills} completed-naturally={natural}")

    # 凭原 ID 在新进程中跑到 idle；下游副本逐键校验。
    rc, out, err = run([SYNC_CLI, db, "drive", "PY-D", dst], timeout=300)
    check(rc == 0 and "DRIVE_DONE" in out and "caught_up=1" in out,
          f"D final drive: rc={rc} out={out[-500:]} err={err[-500:]}")
    rc, out, err = run([SYNC_CLI, db, "verify-replica", dst], timeout=300)
    check(rc == 0 and f"VERIFY_OK keys={n}" in out,
          f"D replica verify: rc={rc} out={out} err={err}")

    # 再驱动一次：没有新页。
    rc, out, err = run([SYNC_CLI, db, "drive", "PY-D", dst], timeout=120)
    check(rc == 0 and "DRIVE_DONE pages=0" in out,
          f"D idempotent re-drive: {out} {err}")

    # 源端在中断后仍可继续写入并被同一订阅增量收到。
    rc, out, err = run([SYNC_CLI, db, "put", "dkey-after", "tail"])
    check(rc == 0, f"D post kill put: {err}")
    rc, p = read_page(db, "PY-D")
    check(rc == 0 and p.get("kind") == "inc",
          f"D post-kill incremental read: {p.get('kind')} {p.get('err')}")
    # D-SEED 导入是订阅创建前的唯一提交（seq1，已由全量交付）；
    # 此后的 dkey-after 是 seq2。
    check(p.get("seq") == "2", f"D post-kill seq: {p.get('seq')}")
    check(p["changes"] == [("put", b"dkey-after", b"tail")],
          f"D post-kill change: {p['changes']}")
    ack(db, "PY-D", p["token"])


def main():
    ensure_binaries()
    root = Path(tempfile.mkdtemp(prefix="dirreg_sync_crash_"))
    print(f"workdir: {root}")
    try:
        case_a_stream_semantics(root)
        case_b_ack_crash_duplicate(root)
        case_c_wal_tail(root)
        case_d_sigkill_drive(root)
    finally:
        print(f"sync crash artifacts retained under {root}")

    print(f"\n==== sync_recovery: {CHECKS} checks, {len(FAILURES)} failures ====")
    if FAILURES:
        for m in FAILURES:
            print(f"  - {m}")
        print("RESULT: FAIL")
        return 1
    print("RESULT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
