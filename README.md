# Süreçler Arası İletişim (IPC): Python ile Pipe Üzerinden Veri Alışverişi

**Enes Koral** · Kastamonu Üniversitesi, Bilgisayar Mühendisliği · Bilgisayar Mühendisliğine Giriş araştırma ödevi · Aralık 2026

| Ödev sütunu | Bu depodaki karşılığı |
| --- | --- |
| Araştırma / proje başlığı | Süreçler arası iletişim |
| Yöntem ve uygulama adımları | Kendi iki örnek sürecin pipe ile veri alışverişini göster → [`ipc_pipe_demo.py`](ipc_pipe_demo.py), [Yöntem](#yöntem-ve-uygulama-adımları) |
| Önerilen araç / kaynak | Python 3 (`subprocess`, `os.pipe`), ek kütüphane yok |
| Beklenen somut çıktı | IPC akış diyagramı → [`diyagram/ipc_akis_diyagrami.svg`](diyagram/ipc_akis_diyagrami.svg) |
| Sonuç ve değerlendirme | [Karşılaştırma](#beklenen-davranışla-karşılaştırma), [Sınırlılıklar](#sınırlılıklar), [Çıkarımlar](#çıkarımlar) |

## Özet

Python ile yazdığım bir ebeveyn ve bir çocuk süreç, işletim sisteminin anonim pipe'ları üzerinden 1005 mesajı kayıpsız ve gönderim sırasıyla takas etti. Isınmış durumda bir mesajın gidiş-dönüş süresi ortalama **0,034 ms** ölçüldü. Pipe tamponu, okuyan olmadığında **64 KiB**'ta doldu ve yazıcıyı durdurdu. Bu sınır yüzünden çift yönlü iletişimde "önce hepsini yaz, sonra oku" yöntemi 4 MiB veride **kilitlendi**; `communicate()` aynı veriyi 0,047 s'de sorunsuz aktardı.

## IPC akış diyagramı

![IPC akış diyagramı](diyagram/ipc_akis_diyagrami.png)

Veri her zaman çekirdekteki tampon üzerinden geçer: ebeveyn Pipe 1'e yazar, çocuk okuyup işler ve cevabı Pipe 2'ye yazar. 2–5. adımlar her mesaj için tekrar eder.

## Amaç ve araştırma soruları

Amaç, birbirinden yalıtılmış iki sürecin işletim sisteminin sağladığı pipe mekanizmasıyla nasıl veri paylaştığını kendi kodumla göstermek ve bu davranışı ölçmektir.

1. İki ayrı süreç pipe üzerinden çift yönlü, sırası bozulmadan ve kayıpsız veri alışverişi yapabilir mi?
2. Okuyan taraf hiç okumazsa yazan taraf ne kadar veri yazabilir; tampon ne zaman dolar?
3. Tek seferde yazılan parça (chunk) boyutu aktarım hızını nasıl etkiler?
4. Çift yönlü pipe kullanımında hangi yanlış yöntem kilitlenmeye (deadlock) yol açar ve nasıl önlenir?

## Temel kavramlar

Her süreç kendi bellek alanında çalışır ve başka bir sürecin değişkenlerine doğrudan erişemez; veri paylaşımı işletim sistemi çekirdeğinin (kernel) aracılığını gerektirir.

| Kavram | Açıklama |
| --- | --- |
| Süreç (process) | Çalışmakta olan program; kendi PID'si, bellek alanı ve dosya tanımlayıcıları (file descriptor) vardır. |
| IPC | Süreçlerin veri ve sinyal alışverişi için kullandığı yollar: pipe, adlandırılmış pipe (FIFO), soket, paylaşımlı bellek, mesaj kuyruğu, sinyal. |
| Anonim pipe | Çekirdek içinde tutulan tek yönlü bir bayt kanalı; bir yazma ucu, bir okuma ucu vardır. Genellikle ebeveyn ile çocuk süreç arasında kullanılır. |
| FIFO düzeni | İlk yazılan bayt ilk okunur; pipe sıralamayı korur ama mesaj sınırlarını korumaz (bayt akışıdır). |
| Tampon (buffer) | Pipe'ın çekirdekteki sınırlı bellek alanı. Dolduğunda yazan süreç bekler; boşsa okuyan süreç bekler. |
| EOF | Tüm yazma uçları kapandığında okuyan tarafın aldığı "veri bitti" işareti. |
| Kilitlenme (deadlock) | İki sürecin birbirini sonsuza kadar beklemesi; burada her iki tamponun da dolmasıyla oluşur. |

Pipe tek yönlü olduğu için çift yönlü iletişim **iki ayrı pipe** gerektirir: biri ebeveynden çocuğa (çocuğun `stdin`'i), biri çocuktan ebeveyne (çocuğun `stdout`'u).

## Yöntem ve uygulama adımları

Tüm deneyler tek dosyada ([`ipc_pipe_demo.py`](ipc_pipe_demo.py)) toplandı. Dosya argümansız çalışınca ebeveyn, `--child <rol>` ile çalışınca çocuk süreç rolünü üstlenir. `os.fork` kullanılmadığı için kod Windows, Linux ve macOS'ta çalışır.

1. **Süreç oluşturma:** Ebeveyn, `subprocess.Popen` ile aynı Python dosyasını çocuk olarak başlatır. `stdin=PIPE` ve `stdout=PIPE` iki anonim pipe açar.
2. **Deney 1 — Mesajlaşma:** Ebeveyn 5 metin mesajını JSON satırı olarak yazar ve her birinin cevabını bekler. Çocuk metni büyük harfe çevirip kendi PID'siyle geri yollar. Ardından ısınmış gidiş-dönüş süresi (RTT) için 1000 kısa mesaj gönderilir. Son olarak ebeveyn yazma ucunu kapatır; çocuğun EOF ile kendiliğinden kapanması beklenir.
3. **Deney 2 — Kapasite:** `os.pipe()` ile bir pipe açılır, yazma ucu bloklamasız moda alınır ve okuyan olmadan `BlockingIOError` alınana kadar 1 KiB'lık bloklar yazılır.
4. **Deney 3 — Hız:** 64 MiB veri, 64 B ile 1 MiB arası beş parça boyutuyla çocuğa gönderilir. Çocuk gelen baytları sayıp toplamı bildirir; eksik bayt varsa program hata verir. Her boyut 3 kez ölçülüp en iyi süre alınır.
5. **Deney 4 — Kilitlenme:** Çocuk okuduğu her baytı geri yazar. (a) Ebeveyn 4 MiB'ı önce tamamen yazmaya çalışır, okumayı sonraya bırakır; 3 s zaman aşımı konur. (b) Aynı iş `communicate()` ile yapılır ve geri gelen veri gönderilenle karşılaştırılır.
6. **Kayıt:** Sonuçlar [`sonuclar/ipc_sonuclar.json`](sonuclar/ipc_sonuclar.json), terminal çıktısı [`sonuclar/cikti_linux.txt`](sonuclar/cikti_linux.txt) dosyasındadır.

**Deney ortamı:** Python 3.13.18, Linux x86-64. Ölçümler tek çalıştırmaya aittir; donanıma ve işletim sistemine göre değişir.

## Bulgular

### Deney 1 — İki süreç arasında mesajlaşma

Ebeveyn (PID 317) ile çocuk (PID 319) farklı süreçlerdi; 5 mesajın hepsi doğru işlenip gönderim sırasıyla geri döndü.

| # | Gönderilen | Geri gelen |
| --- | --- | --- |
| 0 | merhaba süreç | MERHABA SÜREÇ |
| 1 | kastamonu | KASTAMONU |
| 2 | pipe fifo düzenindedir | PIPE FIFO DÜZENINDEDIR |
| 3 | ipc | IPC |
| 4 | son mesaj | SON MESAJ |

- Sıra korundu, veri bozulmadı, PID'ler farklı: üç kontrol de `True`.
- Ebeveyn yazma ucunu kapatınca çocuk "EOF alındı, 1005 mesaj işlendi" yazıp 0 çıkış koduyla kapandı.
- İlk 5 mesajın ortalaması 4,685 ms (çocuk sürecin açılış süresi dahil). Süreç ayaktayken 1000 mesajın ortalama gidiş-dönüşü **0,034 ms**.

### Deney 2 — Tampon kapasitesi

Okuyan olmadan pipe'a **65 536 bayt (64 KiB)** yazılabildi; bir sonraki yazma `BlockingIOError` verdi. Normal (bloklayan) bir yazıcı bu noktada okuyucu veri çekene kadar bekler.

### Deney 3 — Parça boyutuna göre hız (64 MiB)

![Aktarım hızı grafiği](diyagram/hiz_grafigi.png)

| Parça boyutu | write çağrısı | Süre (s) | Hız (MiB/s) |
| --- | --- | --- | --- |
| 64 B | 1 048 576 | 0,621 | 103 |
| 512 B | 131 072 | 0,155 | 413 |
| 4 KiB | 16 384 | 0,054 | 1186 |
| 64 KiB | 1 024 | 0,061 | 1051 |
| 1 MiB | 64 | 0,077 | 837 |

Hız 64 B'tan 4 KiB'a kadar yaklaşık 11 kat arttı, 4 KiB'ta zirve yaptı ve daha büyük parçalarda hafifçe düştü. Hiçbir denemede bayt kaybı olmadı.

### Deney 4 — Kilitlenme ve çözümü

| Yöntem | Sonuç |
| --- | --- |
| (a) Önce 4 MiB'ı tamamen yaz, sonra oku | 3 s içinde bitmedi — **kilitlendi**; süreç zorla sonlandırıldı |
| (b) `communicate()` | 0,047 s'de bitti; geri gelen veri gönderilenle birebir aynı |

## Beklenen davranışla karşılaştırma

Gözlenen davranış beş maddede beklentiyle birebir uyuştu; yalnızca hız eğrisi beklenenden farklı bir şekil gösterdi.

| Konu | Beklenen (teori) | Gözlenen | Uyum |
| --- | --- | --- | --- |
| Sıra | Pipe FIFO'dur, sıra korunur | 1005 mesaj gönderim sırasıyla döndü | Uyumlu |
| Bütünlük | Aynı makinede bayt kaybı olmaz | 15 × 64 MiB aktarımda ve 4 MiB yansıtmada sıfır kayıp | Uyumlu |
| EOF | Tüm yazma uçları kapanınca okuyucu EOF görür | `stdin.close()` sonrası çocuk kendiliğinden çıktı (kod 0) | Uyumlu |
| Kapasite | Linux'ta varsayılan pipe tamponu 16 sayfa = 64 KiB | 65 536 bayt | Uyumlu |
| Kilitlenme | İki tampon dolunca iki süreç birbirini bekler | "Önce yaz, sonra oku" 4 MiB'ta kilitlendi | Uyumlu |
| Hız | Parça büyüdükçe çağrı başına maliyet azalır, hız sürekli artar | 4 KiB'a kadar arttı, sonra %10–30 düştü | Kısmen |

Hızdaki sapmanın muhtemel açıklaması: 64 KiB'tan büyük bir yazma tek seferde tampona sığmaz, yazıcı her 64 KiB'ta okuyucuyu beklemek zorunda kalır ve iki süreç sırayla uyanıp uyur. Büyük blokların bellekte hazırlanması da önbellek (cache) verimini düşürebilir. **Bu bir hipotezdir; bu deneyle doğrulanmadı.**

## Sınırlılıklar

- **Tek platform, tek makine:** Ölçümler Linux'ta alındı. Windows'ta pipe tampon boyutu ve süreç başlatma maliyeti farklıdır; Deney 2'nin bloklamasız modu eski Python sürümlerinde Windows'ta desteklenmeyebilir (kod bu durumu yakalayıp atlıyor).
- **Kısıtlı tekrar:** Hız ölçümleri 3 denemenin en iyisidir; standart sapma hesaplanmadı. Ortamdaki başka işler süreleri etkilemiş olabilir.
- **Python katmanı:** Ölçülen süre yalnızca pipe'ın değil, Python yorumlayıcısının ve JSON işleminin maliyetini de içerir. Aynı deney C ile `pipe()` + `fork()` kullanılarak yapılsa daha yüksek hız beklenir.
- **Yalnızca anonim pipe:** Adlandırılmış pipe, soket ve paylaşımlı bellek gibi diğer IPC yöntemleriyle karşılaştırma yapılmadı.
- **Akraba süreçler:** Anonim pipe yalnızca ebeveyn–çocuk gibi ortak atadan gelen süreçler arasında kurulabilir; birbirinden bağımsız başlatılan iki program bu yöntemle konuşamaz.
- **Hız eğrisinin açıklaması doğrulanmadı:** Büyük parçalardaki düşüş için sunulan neden bir hipotezdir.

## Çıkarımlar

1. **Pipe bir bayt akışıdır, mesaj sınırını uygulama belirler.** Pipe sırayı ve bütünlüğü garanti etti ama bir mesajın nerede bittiğini bilmiyor. Bu yüzden her mesajı satır sonu (`\n`) ile ayıran bir protokol (JSON satırları) kurmak gerekti. Gerçek sistemlerde IPC tasarımının önemli bir kısmı bu çerçeveleme (framing) kurallarıdır.
2. **Sınırlı tampon, çift yönlü iletişimde kilitlenme riski demektir.** 64 KiB'lık tampon, "önce hepsini yaz, sonra oku" mantığını küçük veride çalışır gösterip büyük veride kilitliyor. Bu tür hata testte görünmeyip gerçek kullanımda ortaya çıkar. Çözüm okuma ile yazmayı eşzamanlı yürütmektir: `communicate()`, ayrı iş parçacıkları (thread) veya `select`/asenkron G/Ç.
3. **Toplu yazma, çok sayıda küçük yazmadan hızlıdır ama bir üst sınırı vardır.** 64 B'lık yazmalarda zamanın çoğu çağrı başına sabit maliyete gitti; 4 KiB civarı en verimli bölgeydi. Pratik kural: veriyi tampon boyutunu aşmayan, birkaç KiB'lık parçalar halinde gönder.
4. **Süreç başlatmak, mesaj göndermekten çok daha pahalıdır.** İlk mesajların ortalaması (4,7 ms), ısınmış RTT'nin (0,034 ms) yaklaşık 140 katı. Sürekli veri alışverişi gereken sistemlerde çocuk süreç bir kez başlatılıp açık tutulmalıdır (worker havuzu mantığı).

## Çalıştırma

Python 3.8 veya üstü yeterli, ek kütüphane gerekmez.

```bash
git clone https://github.com/eneskoralofficial-25/ipc-pipe-python.git
cd ipc-pipe-python
python ipc_pipe_demo.py
```

Program dört deneyi sırayla çalıştırır (yaklaşık 10–20 s), sonuçları ekrana ve `ipc_sonuclar.json` dosyasına yazar.

## Depo yapısı

```
ipc_pipe_demo.py              Tüm deneyler (ebeveyn + çocuk süreç rolleri)
diyagram/
  ipc_akis_diyagrami.svg      IPC akış diyagramı (vektörel)
  ipc_akis_diyagrami.png      IPC akış diyagramı (görsel)
  hiz_grafigi.png             Deney 3 hız grafiği
sonuclar/
  ipc_sonuclar.json           Ölçüm sonuçları
  cikti_linux.txt             Terminal çıktısı
```

## Kaynaklar

- [Python `subprocess` belgeleri](https://docs.python.org/3/library/subprocess.html) — `Popen`, `PIPE`, `communicate()` ve kilitlenme uyarısı
- [Python `os.pipe` belgeleri](https://docs.python.org/3/library/os.html#os.pipe)
- [Linux `pipe(7)` kılavuz sayfası](https://man7.org/linux/man-pages/man7/pipe.7.html) — pipe kapasitesi ve EOF davranışı
