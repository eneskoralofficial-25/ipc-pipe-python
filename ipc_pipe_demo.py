"""
Süreçler Arası İletişim (IPC) — Pipe ile iki süreç arasında veri alışverişi
Enes Koral — Bilgisayar Mühendisliğine Giriş haftalık araştırma ödevi

Tek dosya, iki rol:
  python ipc_pipe_demo.py            -> ebeveyn (parent): tüm deneyleri çalıştırır
  python ipc_pipe_demo.py --child    -> çocuk (child): stdin'den okur, stdout'a yazar

Windows, Linux ve macOS'ta çalışır (os.fork kullanılmaz; subprocess + anonim pipe).
"""

import os
import sys
import json
import time
import subprocess
import threading

PY = sys.executable
THIS = os.path.abspath(__file__)


# ---------------------------------------------------------------------------
# ÇOCUK SÜREÇ
# ---------------------------------------------------------------------------
def child_echo():
    """Satır satır JSON mesaj alır, işler, cevabı geri yollar. EOF gelince biter."""
    pid = os.getpid()
    count = 0
    for line in sys.stdin:                      # EOF'a kadar bloklayarak okur
        msg = json.loads(line)
        count += 1
        reply = {
            "seq": msg["seq"],
            "child_pid": pid,
            "received": msg["text"],
            "processed": msg["text"].upper(),
            "length": len(msg["text"]),
        }
        sys.stdout.write(json.dumps(reply, ensure_ascii=False) + "\n")
        sys.stdout.flush()                      # flush olmazsa veri tamponda bekler
    sys.stderr.write(f"[child {pid}] EOF alındı, {count} mesaj işlendi, çıkılıyor\n")


def child_sink():
    """stdin'den gelen tüm baytları okuyup sayar (hız ölçümü için)."""
    total = 0
    buf = sys.stdin.buffer
    while True:
        chunk = buf.read1(1 << 20)
        if not chunk:
            break
        total += len(chunk)
    sys.stdout.write(str(total))
    sys.stdout.flush()


def child_mirror():
    """Okuduğu her baytı aynen geri yazar (deadlock deneyi için)."""
    inp, out = sys.stdin.buffer, sys.stdout.buffer
    while True:
        chunk = inp.read1(4096)
        if not chunk:
            break
        out.write(chunk)
        out.flush()


# ---------------------------------------------------------------------------
# DENEY 1 — Temel çift yönlü veri alışverişi
# ---------------------------------------------------------------------------
def deney1_alisveris():
    print("\n=== DENEY 1: İki süreç arasında pipe ile çift yönlü mesajlaşma ===")
    parent_pid = os.getpid()
    p = subprocess.Popen(
        [PY, THIS, "--child", "echo"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, encoding="utf-8", bufsize=1,
    )
    print(f"Ebeveyn PID = {parent_pid}, Çocuk PID = {p.pid}")

    messages = ["merhaba süreç", "kastamonu", "pipe fifo düzenindedir", "ipc", "son mesaj"]
    replies = []
    t0 = time.perf_counter()
    for i, text in enumerate(messages):
        p.stdin.write(json.dumps({"seq": i, "text": text}, ensure_ascii=False) + "\n")
        p.stdin.flush()
        reply = json.loads(p.stdout.readline())   # cevap gelene kadar bloklar
        replies.append(reply)
        print(f"  gönderildi #{i}: {text!r:28} -> cevap: {reply['processed']!r}")
    first_round_ms = (time.perf_counter() - t0) / len(messages) * 1000

    # Isınmış durumda RTT: süreç zaten ayakta, 1000 kısa mesaj gidip gelir
    N = 1000
    t0 = time.perf_counter()
    for i in range(N):
        p.stdin.write(json.dumps({"seq": 100 + i, "text": "ping"}) + "\n")
        p.stdin.flush()
        p.stdout.readline()
    rtt_ms = (time.perf_counter() - t0) / N * 1000
    print(f"  ilk 5 mesajın ortalaması (süreç açılışı dahil): {first_round_ms:.3f} ms")

    p.stdin.close()                   # yazma ucunu kapat -> çocuk EOF görür
    err = p.stderr.read().strip()
    rc = p.wait()

    sira_dogru = [r["seq"] for r in replies] == list(range(len(messages)))
    veri_dogru = all(r["processed"] == m.upper() for r, m in zip(replies, messages))
    farkli_pid = replies[0]["child_pid"] != parent_pid

    print(f"  çocuk stderr: {err}")
    print(f"  çıkış kodu = {rc}")
    print(f"  sıra korundu (FIFO): {sira_dogru} | veri bozulmadı: {veri_dogru} | "
          f"farklı süreçler: {farkli_pid}")
    print(f"  ısınmış RTT (1000 mesaj ortalaması): {rtt_ms:.3f} ms")
    return {"parent_pid": parent_pid, "child_pid": p.pid, "fifo": sira_dogru,
            "integrity": veri_dogru, "separate": farkli_pid, "eof_exit_code": rc,
            "rtt_ms": round(rtt_ms, 3), "first_round_ms": round(first_round_ms, 3), "child_stderr": err}


# ---------------------------------------------------------------------------
# DENEY 2 — Pipe tampon kapasitesi (yazıcı ne zaman bloklanır?)
# ---------------------------------------------------------------------------
def deney2_kapasite():
    print("\n=== DENEY 2: Pipe tampon kapasitesi ===")
    r, w = os.pipe()
    try:
        os.set_blocking(w, False)      # dolunca beklemek yerine hata versin
    except (OSError, AttributeError) as e:
        print(f"  Bu platformda bloklamasız pipe desteklenmiyor: {e}")
        os.close(r); os.close(w)
        return {"capacity_bytes": None}
    written = 0
    block = b"x" * 1024
    while True:
        try:
            n = os.write(w, block)
            written += n
            if n < len(block):
                block = block[:max(1, len(block) - n)]
        except BlockingIOError:
            break
    print(f"  okuyan olmadan yazılabilen veri: {written} bayt ({written/1024:.0f} KiB)")
    print("  -> Tampon dolduğunda normal (bloklayan) bir yazıcı burada BEKLER.")
    os.close(r); os.close(w)
    return {"capacity_bytes": written}


# ---------------------------------------------------------------------------
# DENEY 3 — Parça (chunk) boyutuna göre aktarım hızı
# ---------------------------------------------------------------------------
def deney3_hiz(total_mb=64):
    print(f"\n=== DENEY 3: Parça boyutuna göre aktarım hızı ({total_mb} MiB veri) ===")
    total = total_mb * 1024 * 1024
    results = []
    for size in [64, 512, 4096, 65536, 1048576]:
        reps = 3
        best = None
        for _ in range(reps):
            p = subprocess.Popen([PY, THIS, "--child", "sink"],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
            chunk = b"a" * size
            n = total // size
            t0 = time.perf_counter()
            for _ in range(n):
                p.stdin.write(chunk)
            p.stdin.close()
            got = int(p.stdout.read())
            dt = time.perf_counter() - t0
            p.wait()
            assert got == n * size, "veri kaybı!"
            best = dt if best is None else min(best, dt)
        mbps = (n * size) / best / (1024 * 1024)
        calls = n
        results.append({"chunk": size, "seconds": round(best, 4),
                        "MiB_per_s": round(mbps, 1), "write_calls": calls})
        print(f"  parça {size:>8} B | {calls:>8} write çağrısı | {best:7.3f} s | {mbps:8.1f} MiB/s")
    return results


# ---------------------------------------------------------------------------
# DENEY 4 — Çift yönlü pipe'ta kilitlenme (deadlock) ve çözümü
# ---------------------------------------------------------------------------
def deney4_deadlock(size=4 * 1024 * 1024, timeout=3.0):
    print(f"\n=== DENEY 4: Çift yönlü pipe'ta kilitlenme ({size//1024//1024} MiB) ===")
    data = os.urandom(size)

    # (a) Yanlış yöntem: önce hepsini yaz, sonra oku
    p = subprocess.Popen([PY, THIS, "--child", "mirror"],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
    done = threading.Event()

    def naive():
        try:
            p.stdin.write(data)
            p.stdin.close()
            done.set()
        except Exception:
            pass

    th = threading.Thread(target=naive, daemon=True)
    th.start()
    th.join(timeout)
    deadlocked = not done.is_set()
    print(f"  (a) 'önce hepsini yaz, sonra oku': {timeout:.0f} s içinde bitti mi? "
          f"{'HAYIR -> KİLİTLENME' if deadlocked else 'evet'}")
    p.kill(); p.wait()

    # (b) Doğru yöntem: communicate() yazma ve okumayı eşzamanlı yürütür
    p = subprocess.Popen([PY, THIS, "--child", "mirror"],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    t0 = time.perf_counter()
    out, _ = p.communicate(data, timeout=30)
    dt = time.perf_counter() - t0
    ok = out == data
    print(f"  (b) communicate(): {dt:.3f} s, gelen veri gönderilenle birebir aynı: {ok}")
    return {"naive_deadlock": deadlocked, "communicate_ok": ok,
            "communicate_s": round(dt, 3)}


# ---------------------------------------------------------------------------
def main():
    print(f"Python {sys.version.split()[0]} | platform: {sys.platform}")
    results = {
        "platform": sys.platform,
        "python": sys.version.split()[0],
        "deney1": deney1_alisveris(),
        "deney2": deney2_kapasite(),
        "deney3": deney3_hiz(),
        "deney4": deney4_deadlock(),
    }
    with open("ipc_sonuclar.json", "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    print("\nSonuçlar ipc_sonuclar.json dosyasına yazıldı.")


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--child":
        {"echo": child_echo, "sink": child_sink, "mirror": child_mirror}[sys.argv[2]]()
    else:
        main()
