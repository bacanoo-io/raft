# hashicorp/raft módosítási terv

2026\. dec. 27. · @Rawennum

## Összefoglaló

A cél a gyors írás és a gyors, konzisztens olvasás együtt. Először két megbízhatósági hibát kell javítani, utána jön a kötegkorlát, a főszáltól független konzisztens olvasás (M6), majd a leader párhuzamos lemezírása (M4). Az M4 prototípusa a szimulált mérésben felére csökkentette az egyklienses késleltetést.

A módosítások saját forkba kerülnek. A terv a könyvtár `main` ágára készült (`dd4346d`, 2026. november 23.). A viselkedést módosító új funkciók mind kikapcsolt alapértékkel kerülnek be, így a meglévő felhasználóknál semmi sem változik. A hálózati protokollhoz egyik lépés sem nyúl, ezért a node-ok egyenként frissíthetők.

## Kiindulási mérések

A szűk keresztmetszet a lemezírás és a kötegméret, nem a CPU.

| Terhelés | Mai kód | Párhuzamos leader-írás (prototípus) |
| --- | --- | --- |
| 1 kliens, p50 késleltetés | 4,7 ms | 2,4 ms |
| 512 kliens, `MaxAppendEntries=64` | kb. 22 000 op/s | kb. 22 000 op/s |
| 512 kliens, `MaxAppendEntries=512`, `BatchApplyCh` | kb. 38 000 op/s | 42 000–45 000 op/s |

Környezet: 3 node egy gépen, TCP localhoston, szimulált 2 ms-os fsync, 256 bájtos bejegyzések, 2 CPU-mag. Valódi lemezen és hálózaton a számokat újra kell mérni.

A pipeline-holtpont az alapértelmezett `MaxRPCsInFlight=2` mellett 8 futásból 8-szor előjött, a javítással egyszer sem.

### Konzisztens olvasás ma

Terhelés nélkül a `VerifyLeader` gyors, párhuzamos írás mellett viszont elveszti az előnyét. A kérés ugyanazon a főszálon vár, amely a lemezírás alatt blokkol.

| Terhelés | `Barrier`, p50 | `VerifyLeader`, p50 |
| --- | --- | --- |
| 1 olvasó, nincs írás | 4,7 ms | 0,02 ms |
| 1 olvasó, 64 író | 10,2 ms | 4,8 ms |
| 64 olvasó, 64 író | 10,2 ms | 10,3 ms |

A `VerifyLeader` ideje csak a vezető szerep megerősítését méri, az FSM bevárását nem. A környezet a fentivel azonos, két futás alapján.

## Ütemterv

A sorok a megvalósítás sorrendjében állnak, mindegyik külön PR. Az M1 és az M2 egymástól függetlenül is beolvasztható.

| Lépés | Módosítás | Várt haszon | Méret | Kockázat | Előfeltétel |
| --- | --- | --- | --- | --- | --- |
| B1 | Badger log-tároló ellenőrzése és beállítása | Ténylegesen tartós írás, valós kiinduló számok | Kicsi | Alacsony | – |
| M0 | Klaszterszintű benchmark, írás és olvasás együtt | Mérhető minden további lépés | Kicsi | Alacsony | B1 |
| M1 | Pipeline-holtpont javítása | Nem áll le végleg a replikáció | Kicsi | Alacsony | – |
| M2 | `lastLog` javítása csonkolás után | Helyes állapot lemezhiba után | Kicsi | Alacsony | – |
| M3 | Bájtalapú kötegkorlát | Nagyobb kötegek, a Badger tranzakciós korlátja alatt | Kicsi | Alacsony | M0 |
| M6 | `ReadIndex` API a főszálon kívül | Írás mellett is gyors, konzisztens olvasás | Közepes | Közepes | M0 |
| M4 | Párhuzamos leader-írás | Kisebb írási késleltetés | Nagy | Magas | B1, M0, M1, M2 |
| M8 | Lease-alapú olvasás (opcionális) | Olvasás hálózati kör nélkül | Nagy | Magas | M6 |
| M5 | Beragadt lemez felismerése | Átáll a klaszter, ha a leader lemeze lefagy | Közepes | Közepes | M1 |
| M7 | Snapshot egyszeri olvasása | Feleannyi lemezolvasás küldéskor | Közepes | Közepes | – |

Az alkalmazás oldali beállítások (lásd lejjebb) a könyvtár módosítása nélkül, azonnal elkezdhetők.

## A fork kezelése

A fork az M0 előtt készül el, és megtartja az eredeti modulnevet. A `raft-wal` és a `raft-boltdb` is a `github.com/hashicorp/raft` típusait használja, átnevezés után nem illeszkednének.

1. Fork a `dd4346d` commitról, védett `main` ággal.
2. A `go.mod` modulneve változatlan marad.
3. CI: teljes tesztkészlet, `-race`, `fuzzy`, `raft-compat`.
4. Saját verziócímkék, például `v1.8.0-fork.1`.
5. Az alkalmazás `go.mod` fájljában `replace` mutat a forkra:

```go
replace github.com/hashicorp/raft => github.com/<szervezet>/raft v1.8.0-fork.1
```

- **Csak a fő modulban hat:** a `replace` sort minden olyan alkalmazásba külön fel kell venni, amely a forkot használja.
- **Upstream követése:** havonta, valamint minden új upstream kiadásnál és biztonsági javításnál. Az átvétel után az M0 benchmarkot is futtatni kell.
- **Kis eltérés:** minden lépés külön commit, az új kód lehetőleg külön fájlban, hogy kevés legyen az ütközés.
- **Visszaadható javítások:** az M1 és az M2 általános hibajavítás. Ha az upstream befogadja őket, a forkban nem kell tovább karbantartani.
- **Licenc:** a könyvtár MPL-2.0 licencű. A fájlfejlécek maradnak, és terjesztéskor a módosított fájlok forrását elérhetővé kell tenni; a részleteket jogásszal érdemes egyeztetni.

## Módosítások részletesen

### B1: Badger log-tároló

A log-tároló most BadgerDB. Az első teendő a `SyncWrites` ellenőrzése, mert az alapértéke `false`. Így az írás túléli a folyamat leállását, áramszünetet vagy kernelhibát viszont nem feltétlenül. A Raft arra épül, hogy a visszaigazolt bejegyzés és szavazat már a lemezen van.

```go
opts := badger.DefaultOptions(raftDir).
	WithSyncWrites(true).        // kötelező a Raft-loghoz és a szavazatokhoz
	WithDetectConflicts(false).  // csak ha a Raft az egyetlen író
	WithNumVersionsToKeep(1)
```

| Badger-tulajdonság | Hatás | Teendő |
| --- | --- | --- |
| `SyncWrites=false` az alap | A gyors írás része lehet az elhagyott fsync | Újramérés `true` értékkel |
| Egy tranzakció legfeljebb a memtábla 15%-a, alapból kb. 9,6 MB | A nagy köteg `ErrTxnTooBig` hibát ad | Az M3 korlátja legyen kisebb, például 4 MB |
| A `WriteBatch` a túl nagy köteget több tranzakcióra bontja | Hiba után a köteg egy része bent maradhat | Egy `StoreLogs` hívás egy tranzakció legyen |
| 1 MB feletti érték külön értéklogba kerül, ennek fsync-hibáját a kód csak naplózza | Hibás írás sikeresnek látszhat | A bejegyzések maradjanak 1 MB alatt |
| A törlés csak jelölést ír | Log-tömörítés után lassulhat a `FirstIndex` | Első és utolsó index memóriában tartása |
| Kompaktálási torlódásnál az írás megáll | Kiugró p99, blokkolt főszál | p99 figyelése hosszú terheléses tesztben |

- **Olvasás:** a friss logokat a `LogCache` memóriából adja, a konzisztens olvasás pedig az FSM-ből történik. A log-tároló olvasási sebessége ezért ritkán számít; az M6 hozza a valódi gyorsulást.
- **Külön példány:** ha az FSM is Badgert használ, a log és az FSM külön adatbázisban legyen. Az FSM `SyncWrites=false` beállítással is futhat, ha induláskor a snapshotból és a logból áll helyre. Az adatok így sem vésznek el, és elmarad a kettős fsync.
- **Dupla fsync:** `SyncWrites=true` mellett a Badger minden írásnál az értéklogot és a memtábla WAL-ját is szinkronizálja. A `raft-wal` egy fsyncet használ, ezért érdemes vele összemérni.
- **Kész, ha:** kényszerített gépleállítás után minden visszaigazolt bejegyzés megvan, és elkészült a Badger (`true`), Badger (`false`) és `raft-wal` összehasonlítás.

### M0: Klaszterszintű benchmark

- **Hol:** új `cluster_bench_test.go`. Ma csak egy memóriabeli log-benchmark van a repóban.
- **Mit:** 3 node, valódi TCP, állítható fsync-késleltetés, RTT és író–olvasó arány. Kimenet: op/s, p50, p99, átlagos kötegméret, foglalás műveletenként.
- **Kész, ha:** öt egymás utáni futás p50 értéke 10%-on belül szór. A mostani mérésben 64 kliensnél ennél nagyobb volt a szórás.

### M1: Pipeline-holtpont

- **Hol:** `replication.go`, `pipelineDecode`.
- **Ok:** elutasított válasz után a dekódoló kilép, és senki sem olvassa tovább a válaszokat. A küldő ezután örökre várakozik az `AppendEntries` hívásban, és a `Shutdown` is beragad.
- **Mit:** a dekódoló kilépéskor zárja le a pipeline-t, ez felszabadítja a küldőt.

```go
defer close(finishCh)
defer func() { _ = p.Close() }()
```

- **Figyelni kell:** a `Close` így kétszer is lefut. A beépített hálózati transport ezt kezeli, a külső `AppendPipeline` megvalósításoknál a dokumentációban kell előírni.
- **Kész, ha:** a regressziós teszt (lassú follower, egy hibás írás) átmegy, a javítás nélkül pedig elbukik.
- **Addig is:** a `MaxRPCsInFlight: 1` kikapcsolja a pipeline-t, és megkerüli a hibát.

### M2: `lastLog` csonkolás után

- **Hol:** `raft.go`, `appendEntries`, a `DeleteRange` hívás után. A kódban TODO jelzi.
- **Ok:** ha a törlés sikerül, de a következő `StoreLogs` nem, a node már törölt bejegyzéseket tart a log végének.
- **Mit:** sikeres törlés után azonnal vissza kell állítani a `lastLog` értékét az ütköző bejegyzés előtti indexre. A hozzá tartozó term az előző bejegyzésé a kérésben, első elemnél a `PrevLogTerm`.
- **Kész, ha:** hibát befecskendező tárolóval a `LastIndex()` megegyezik a tároló valódi utolsó indexével, és a follower utána felzárkózik.

### M3: Bájtalapú kötegkorlát

- **Hol:** `config.go`, valamint `replication.go`, `setNewLogs`.
- **Mit:** új `MaxAppendBytes` beállítás, a 0 korlátlant jelent. A `setNewLogs` megáll, ha a köteg eléri a korlátot, de egy bejegyzést mindig elküld.
- **Ugyanitt:** a szelet a tényleges darabszámra foglaljon helyet. Ma egyetlen bejegyzéshez is 64 elemnyit foglal; mérve kb. 380 ns helyett 100 ns.
- **Kész, ha:** 1 MB-os bejegyzésekkel, `MaxAppendEntries=512` mellett egy RPC sem lépi túl a korlátot egy bejegyzésnél többel.

### M4: Párhuzamos leader-írás

- **Hol:** `raft.go`, `dispatchLogs`, valamint `log_cache.go`.
- **Ok:** a leader ma megvárja a saját fsyncjét, és csak utána értesíti a replikátorokat. A két várakozás összeadódik.
- **Mit:** új `ParallelLeaderWrite` beállítás, alapértéke `false`. Bekapcsolva a sorrend:

1. A köteg bekerül a `LogCache`-be, még lemezírás nélkül.
2. A `lastLog` előrelép, és a replikátorok értesítést kapnak.
3. Lefut a `StoreLogs` a főszálon.
4. Csak siker után számít bele a leader a többségbe (`commitment.match`).

- **Kötelező szabályok:**
  - A leader a saját példányát sosem számolhatja be a kész lemezírás előtt.
  - Ha a köteg nagyobb a cache-nél, vagy nincs `LogCache`, a régi sorrend fut.
  - Írási hibánál a leader lelép, üríti a cache-t, és a `lastLog`-ot a tárolóból olvassa vissza. Különben nem létező bejegyzésekkel indulhatna választáson.
  - Hiba esetén a művelet eredménye bizonytalan: a followerek többsége már tárolhatja. Ezt az `Apply` dokumentációjában le kell írni.
- **Kész, ha:** az egyklienses p50 legalább 30%-kal csökken az M0 benchmarkon, és az összes összeomlási teszt átmegy.
- **Előzmény:** a [579-es draft PR](https://github.com/hashicorp/raft/pull/579) háttérszálas írással oldja meg ugyanezt. A fenti változat egyszerűbb, de a főszál az írás alatt továbbra is blokkol, így az olvasást önmagában nem gyorsítja. Ezért kell az M6-nak a főszálon kívül futnia. Ha az M0 szerint a főszál így is szűk keresztmetszet, a háttérszálas írás a következő lépés.

### M5: Beragadt lemez felismerése

- **Hol:** `raft.go`, `dispatchLogs`, valamint `replication.go`, `heartbeat` és a replikációs ciklusok.
- **Ok:** ha a leader lemezírása sosem tér vissza, a főszál áll, de a heartbeat tovább megy. Így a followerek nem indítanak választást.
- **Mit:** új `LeaderStoreTimeout` beállítás, a 0 kikapcsoltat jelent. Az írás kezdetét atomikus változó rögzíti. A korlát túllépése után a leader nem küld sem heartbeatet, sem üres `AppendEntries`-t.
- **Figyelni kell:** mindkét üzenettípust le kell állítani, mert bármelyik életben tartja a leadert.
- **Kész, ha:** blokkoló tárolóval a másik két node új leadert választ, és a régi az írás visszatérése után followerré válik.

### M6: `ReadIndex` API

- **Hol:** `api.go`, `raft.go`, `fsm.go`.
- **Ok:** a `VerifyLeader` a leader főszálán fut, amely minden lemezírás alatt blokkol.
- **Mit:** új `ReadIndex(timeout)` hívás, amely három lépést fog össze:

1. Rögzíti a commit indexet, ha a leader ebben a termben már véglegesített bejegyzést.
2. Megerősíti a vezető szerepet a többségnél, a `VerifyLeader` mintájára.
3. Megvárja, amíg az FSM ténylegesen alkalmazza az adott indexet.

- **Figyelni kell:**
  - A `lastApplied` az FSM-sorba helyezést jelzi, nem a végrehajtást. A no-op bejegyzések el sem jutnak az FSM-hez, ezért a várakozás ezeken nem akadhat el. Külön számláló kell a `runFSM`-be.
  - A megerősítéshez csak a kérés után elküldött üzenetek válasza számíthat. A mai `VerifyLeader` a kódolvasás alapján egy korábban elküldött heartbeat válaszát is elfogadja; ezt teszttel kell igazolni.
- **Főszálon kívül:** külön goroutine rögzíti a commit indexet, és számolja a followerek válaszait. A heartbeat a followeren már ma is külön, gyors úton fut.
- **Összevonás:** az egyszerre érkező olvasások egyetlen megerősítő körön osztoznak. Aki a kör indulása után érkezik, a következő körre vár.
- **Később:** lease-alapú olvasás (M8) a [LeaseGuard](https://arxiv.org/abs/2512.15659) szerint. A mai `LeaderLeaseTimeout` erre nem alkalmas.
- **Kész, ha:** hálózati szakadás és leaderváltás közben a linearizálhatósági teszt nem talál elavult olvasást. Az M0 benchmarkon 64 író mellett az egyolvasós p50 1 ms alatt marad (ma 4,8 ms).

### M7: Snapshot egyszeri olvasása

- **Hol:** `file_snapshot.go`, `replication.go`, `sendLatestSnapshot`.
- **Ok:** az `Open` a CRC miatt végigolvassa a fájlt, majd a küldés újra.
- **Mit:** opcionális interfész, amely küldés közben számolja a CRC-t. Az utolsó blokkot csak sikeres ellenőrzés után adja ki, így a follower hibás snapshotot nem fogadhat el teljesként.
- **Marad a régi:** az FSM visszaállítása előtt továbbra is teljes ellenőrzés kell, mert a `Restore` nem vonható vissza.
- **Kész, ha:** szándékosan sérült fájlnál a follower elutasítja a snapshotot, és a küldés egyszer olvassa a fájlt.

### M8: Lease-alapú olvasás (opcionális)

- **Mikor kell:** ha az M6 után a megerősítő hálózati kör még mindig túl lassú, például távoli node-oknál.
- **Mit:** a leader a lease ideje alatt helyben szolgálja ki az olvasást. Új leader csak a régi lease lejárta után véglegesíthet írást.
- **Feltétel:** a node-ok órájának eltérése ismert korláton belül maradjon. Enélkül elavult olvasás lehetséges.
- **Bekapcsolás:** csak akkor, ha már minden node az új verziót futtatja. Vegyes klaszteren nem biztonságos.
- **Előtte:** a teljes LeaseGuard-cikk feldolgozása és részletes terv, mert ez a terv csak a kivonatra épül.
- **Kész, ha:** az M6 linearizálhatósági tesztje eltolt órákkal és hosszú folyamatmegállással is átmegy.

## Alkalmazás oldali beállítások

| Beállítás | Teendő | Mire kell figyelni |
| --- | --- | --- |
| Műveletek kötegelése | Több művelet egy Raft-bejegyzésben | Hiba esetén az egész köteg együtt bukik |
| Tömörítés | Csak nagyobb bejegyzéseknél, az `Apply` előtt | Előbb minden node-nak tudnia kell kitömöríteni |
| `MaxAppendEntries`, `BatchApplyCh` | 64-ről fokozatosan 256–512-re, méréssel | A `BatchApplyCh` mellett az `Apply` timeoutja nem garantált |
| `MaxRPCsInFlight` | Helyi hálózaton marad 2, nagy RTT-nél emelhető | M1 nélkül inkább 1 |
| `TrailingLogs` | Legalább kétszer annyi bejegyzés, mint amennyi egy snapshot telepítése alatt érkezik | A túl nagy érték Badgernél több lemezhelyet és kompaktálást jelent |
| Log-tároló | Badger `SyncWrites=true` beállítással, összemérve a `raft-wal`-lal | Részletek a B1 lépésnél |
| Lemez | Dedikált, alacsony fsync-késleltetésű meghajtó | A p99-et kell mérni, nem az átlagot |

## Tesztelés és bevezetés

Az M4, M5, M6 és M8 csak hibainjektálásos tesztek után használható éles klaszteren.

**Minden PR-nél**

- [ ] Teljes tesztkészlet, `-race` kapcsolóval is
- [ ] A `fuzzy` és a `raft-compat` tesztek
- [ ] M0 benchmark előtte és utána, az eredmény a PR leírásában

**Az M4-hez külön**

- [ ] Leader leállítása a replikáció után, de a saját lemezírás előtt
- [ ] Leader írási hibája, miközben a followerek már tárolták a köteget
- [ ] Leaderváltás és vezetőátadás folyamatos írás közben
- [ ] Snapshot-visszaállítás utáni indexugrás a cache-ben
- [ ] Minden node azonos sorrendben ugyanazokat a bejegyzéseket alkalmazza

**Bevezetés**

1. Új verzió telepítése node-onként, az új beállítások kikapcsolva.
2. Bekapcsolás teszt-klaszteren, éleshez hasonló terheléssel.
3. Élesben először a followereken, végül a leaderen.
4. Visszaállás: a beállítás kikapcsolása és a node újraindítása. A lemezen tárolt formátum nem változik.

**Figyelt metrikák:** `raft.commitTime`, `raft.leader.dispatchLog`, `raft.rpc.appendEntries.storeLogs`, `raft.leader.oldestLogAge`, `raft.rpc.installSnapshot`, valamint a főszál és az FSM-szál telítettsége.

## Ami most kimarad

- **Közös kódolás a followereknek:** csak akkor, ha a profilozás szerint a msgpack-kódolás a CPU-idő jelentős része.
- **Folytatható snapshot-átvitel és joint consensus:** mindkettő protokollváltozás, külön tervet igényel.
- **Erasure coding (CRaft, FlexRaft) és üzenettovábbítás (PigPaxos):** protokollváltozás, és 3 node-nál kevés haszonnal jár.

## Nyitott kérdések

- Mekkora a Badger `SyncWrites` értéke most, és az FSM is Badgerben van?
- Mekkora egy átlagos bejegyzés, és mennyi az RTT a node-ok között?

## Források

- [hashicorp/raft forráskód](https://github.com/hashicorp/raft)
- [612-es issue: leáll a replikáció egy follower felé](https://github.com/hashicorp/raft/issues/612)
- [579-es draft PR: párhuzamos leader-írás](https://github.com/hashicorp/raft/pull/579)
- [Consul: nagy klaszterek üzemeltetése](https://developer.hashicorp.com/consul/docs/architecture/scale)
- [rqlite: teljesítmény](https://rqlite.io/docs/guides/performance/)
- [LeaseGuard: Raft Leases Done Right](https://arxiv.org/abs/2512.15659) (csak a kivonat alapján)
- [BadgerDB forráskód](https://github.com/dgraph-io/badger) (v4, `78b99b8`)
