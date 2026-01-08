Můj myšlenkový postup spočíval nejprve v rozdělení úkolu na menší, snadno splnitelné části. Na základě toho vzniklo teoretické 
řešení ve formě flow (viz „pseudodiagram“), který jsem vytvářel výhradně pro vlastní potřebu.

Program byl v počáteční fázi implementován bez jakéhokoli multithreadingu a kontrolních mechanismů – čistě za účelem ověření, 
zda navržené flow dává smysl. Teprve následně byly postupně doplněny jednotlivé kontroly a jako poslední i multithreading. 
Koncepce multithreadingu je popsána přímo v kódu.

Zádrhely
Konkrétně významným zádrhelem bylo propojení ClickHouse s Kafkou. Nakonec jsem zjistil, že Kafka server měl v konfiguraci zakázána 
veškerá odchozí připojení, a to jak přes IPv4, tak IPv6. Bohužel ani Kafka error log nebyl v tomto případě příliš nápomocný, jelikož 
jsem narážel na nekonzistentní chování. Až po několika úpravách jsem se dostal k chybovému hlášení, které mě navedlo k přesné změně 
potřebné v konfiguraci serveru.

Dalším problémem byla samotná transformace dat. Po prvním návrhu a implementaci jsem si uvědomil, jak neoptimální toto řešení bylo, 
protože porušovalo princip imutability. Serializoval jsem vlastní struktury, čímž vznikala zbytečná operace – bylo by nutné je znovu 
ručně balit do formátu capnp.

Posledním problematickým bodem byla Grafana. Domnívám se, že jsem splnil všechny požadavky s výjimkou části označené jako „Retention 
of aggregated data“. K tomuto bodu jsem nenašel uspokojivé řešení. Ačkoli určitá možnost existuje, nejsem si jistý její správností.

K dodatečným úpravám kódu došlo z důvodu nespokojenosti s jeho kvalitou. Obecně jsem se snažil psát kód expresivně především pro 
vlastní orientaci, avšak s odstupem času si uvědomuji, že v produkčním prostředí to není podstatné. Mezi provedené změny patřily zejména:
    optimalizace vytváření protokolů s využitím smart pointerů tak, aby byl konfigurační objekt zrušen ihned po svém použití při vytváření producerů, consumerů a topiců,

    zavedení JSON konfigurace, která odstranila původní řešení s rolemi a sjednotila konfiguraci do jediné funkce,

    odstranění zbytků nepoužívaného kódu.

V tomto týdnu jsem provedl další refaktoring, který ještě lépe zorganizoval vytváření protokolů pomocí návrhového vzoru factory. 
Pro tento účel byla založena samostatná větev. Řešení nyní spoléhá pouze na znalost názvu consumeru, produceru nebo topicu uvedeného 
v konfiguraci. Při jejich vytváření pak stačí zadat jméno a systém je automaticky vytvoří a nakonfiguruje v jednom kroku.

Zpětně si také uvědomuji, že jsem si dostatečně nepředstavil, jak aplikace běží na origin serveru a zpracovává data ze všech jednotlivých 
PoPů, a v důsledku toho jsem neaplikoval odpovídající škálování. Samotné nastavení počtu konzumentů v Kafka Engine není zásadní problém, 
nicméně bylo by nutné upravit multithreadovou logiku. Třída ConfigBasedFactory totiž umožňuje vytvořit libovolný počet consumerů a producerů.

Řešení by pravděpodobně spočívalo v partitionování dat přicházejících do topiku http_log, aby byl zachován princip one consumer per partition. 
Toto logické rozdělení by vyžadovalo vhodný partition key, přičemž ideálním kandidátem se jeví resourceId. Tímto způsobem by mohlo paralelně běžet 
několik instancí stejné stream-processing aplikace. Použití klíče je důležité pro logické rozdělení dat a omezení závislosti na round-robin distribuci. 
Pořadí zpráv je následně zajištěno pomocí offsetů, které si jednotliví konzumenti ve stejné skupině koordinují s Kafkou, jež tyto offsety uchovává.

Škálovatelný postup po transformaci dat může mít více podob. Jednou z možností je zachovat ekvivalentní počet partitionů i v topiku s transformovanými 
logy. To znamená, že pokud jsou například všechna data s resourceId = 345 směrována do partition 1 v topiku http_log, budou směrována do stejné partition 
i v topiku http_log_transformed. V takovém případě je však nutné ručně nastavit partitionování i pro Kafka Engine tabulku v ClickHouse. Protože takových 
tabulek může existovat větší množství, je vhodné, aby jeden partition obsluhoval více klíčů, například na základě geografické lokace. Pokud je například 
známo, že dané resourceId odpovídá regionu EU-WEST, mohou být tato data sdružena do stejné partition, přičemž konkrétní rozdělení vždy závisí na daném use case.
