# Verzuimrisico per sector en bedrijfsgrootte

**Een data- en AI-engineeringbenadering voor een inkomensverzekeraar**

**Vak:** Data and AI Engineering, Erasmus Universiteit Rotterdam\
**Docent:** prof.dr.ir. M. Janssen\
**Auteur:** Stefan Schurgers\
**Studentnummer:** 832770\
**Code:** <https://github.com/stefancodecommit/AOV_Lakehouse>\
**Datum:** *(datum van inleveren)*

---

## Managementsamenvatting

**Vraag.** Als inkomensverzekeraar is ons schaderisico in de kern een verzuimrisico, en dat
verschilt sterk per sector en bedrijfsgrootte. Onze eigen benchmarks zijn gebaseerd op
privacygevoelige gegevens en daarom niet overal bruikbaar. Dit project onderzoekt welke
bedrijfskenmerken samengaan met hoger verzuim, met uitsluitend openbare gegevens van het
CBS en de KVK.

**Aanpak.** Er is een dataplatform gebouwd dat de openbare cijfers maandelijks automatisch
ophaalt, controleert, combineert en klaarzet in een dashboard voor de data-analist. Elk getal
is herleidbaar tot de bron, voorlopige cijfers zijn herkenbaar, en een eenvoudige,
controleerbare risico-index toont per sector en grootteklasse hoeveel hoger of lager het
verzuim is dan landelijk, hoe stabiel dat is en of het stijgt.

**Resultaat.**

- De **zorg** heeft 41% meer verzuim dan landelijk; daar verzuimen meer mensen, langer en
  vaker door het werk (besmetting, emotioneel zwaar werk). Horeca en landbouw liggen
  ongeveer 40% lager.
- Het verzuim **stijgt met de bedrijfsgrootte**: kleine bedrijven zitten op de helft van
  landelijk, grote 16% erboven.
- De niveaus zijn stabiel: in een **terugtoets** lag een sector die hoger of lager scoorde,
  een jaar later steeds nog aan dezelfde kant. Een trend beschrijft, maar voorspelt niet.
- Per sector is bekend hoeveel bedrijven het betreft, ook hoeveel van zelfstandigen.

**Waarde.** Een onafhankelijke, privacyvrije benchmark van de hele markt naast onze eigen
cijfers; een kwartaalsignaal vóórdat stijgend verzuim in de schadelast zichtbaar wordt; en
onderbouwing voor preventiegesprekken met werkgevers. Wat eerder handwerk was, is nu een
herhaalbaar en gecontroleerd proces.

**Risico's.** De grootste risico's zitten in het gebruik, niet in de gegevens: een
sectorcijfer toepassen op één werkgever, werknemerscijfers gebruiken voor zelfstandigen, of
premies naar sector differentiëren op een manier die indirect een groep benadeelt. Er worden
geen persoonsgegevens van verzekerden verwerkt.

**Advies.** Begin met een pilot van enkele maanden. Gebruik de index als benchmark naast de eigen cijfers en op groepsniveau;
instrueer analisten en accountmanagers over de randvoorwaarden; laat compliance
premiedifferentiatie beoordelen; en koppel aan eigen schadegegevens pas na een DPIA.
Technisch zijn een back-up buiten de eigen machine, de overstap naar Azure volgens het
clouddesign en meldingen bij fouten de volgende stappen.

---

## 1. Introductie van het vraagstuk

### 1.1 Aanleiding en organisatiebehoefte

De organisatie in dit project is een verzekeraar van inkomensverzekeringen: zij keert uit
wanneer een verzekerde ziek is of niet meer kan werken. Het schaderisico van zo'n
verzekeraar is in de kern een verzuimrisico. Hoe vaak en hoe lang mensen verzuimen,
verschilt sterk per sector en per bedrijfsgrootte. De verzekeraar heeft daarom een
betrouwbaar en actueel beeld nodig van die verschillen: om risico's te beoordelen, de
portefeuille te bewaken en werkgevers te adviseren over preventie.

De verzekeraar heeft eigen benchmarks, gebaseerd op polis- en schadegegevens. Die bevatten
privacygevoelige gegevens, waaronder gezondheidsgegevens van verzekerden, en kunnen in dit
project niet worden gebruikt. De op één na beste bron is openbaar: de verzuimstatistieken
van het CBS. Die vervangen de eigen cijfers niet, maar zijn **privacyvrij**, beslaan **de
hele markt** (ook sectoren waar de verzekeraar weinig polissen heeft) en zijn
**onafhankelijk** van de eigen portefeuille.

Het probleem is dat die cijfers verspreid staan over meerdere CBS-tabellen met eigen
codes, voorlopige en definitieve versies, en een sectorindeling die in 2025 is vernieuwd
(SBI 2008 naar SBI 2025). Handmatig combineren is traag, foutgevoelig en niet herhaalbaar;
dit project maakt er een automatisch, gecontroleerd en herleidbaar dataproduct van.

### 1.2 Doelen

1. **Risico's per SBI-sector en grootteklasse vinden** met een privacyvrije, externe
   benchmark, naast de eigen benchmarks van de verzekeraar.
2. **Vroeg signaleren:** stijgend verzuim in een sector per kwartaal zichtbaar maken,
   voordat het in de schadelast te zien is.
3. **Preventieadvies onderbouwen** met cijfers over de aard van het verzuim (frequentie,
   duur, werkgerelateerdheid, oorzaken), inclusief foutmarges.
4. **Elk risico wegen naar omvang:** hoeveel bedrijven een sector en grootteklasse omvatten,
   ook bedrijven van zelfstandigen.

### 1.3 Onderzoeksvragen en aannames

De hoofdvraag is: **welke bedrijfskenmerken (sector en grootteklasse) gaan samen met
hoger ziekteverzuim?** Daaruit volgen zes deelvragen:

1. Welke sectoren hebben het hoogste en laagste verzuim, en hoe ver liggen ze van het
   landelijk gemiddelde?
2. Stijgt of daalt het verzuim met de bedrijfsgrootte?
3. Zijn die verschillen stabiel in de tijd, of stijgen bepaalde sectoren of
   grootteklassen?
4. Waar het verzuim hoog is: wat zit erachter? Meer mensen die verzuimen, langer verzuim,
   of meer werkgerelateerd verzuim?
5. Is een verschil echt, of valt het binnen de foutmarge van de enquête?
6. Hoeveel bedrijven vertegenwoordigt elke sector en grootteklasse, zodat een hoog
   percentage kan worden afgewogen tegen het aantal bedrijven?

Bij deze vragen gelden de volgende **aannames en beperkingen**:

- **Werknemers, geen zelfstandigen.** De verzuimcijfers van het CBS beschrijven
  werknemers. Voor producten voor zelfstandigen zijn ze een benadering, geen meting.
- **Sector of grootte, niet beide.** Het CBS publiceert verzuim per sector *of* per
  grootteklasse, nooit gecombineerd ("kleine bouwbedrijven" bestaat niet in de bron).
- **Samenhang, geen oorzaak.** Een sector met hoog verzuim is een groep met een hoger
  risico; de cijfers zeggen niet waarom, en niets over één bedrijf of persoon.
- **Voorlopige cijfers.** De nieuwste kwartalen zijn voorlopig en kunnen nog wijzigen.
- **Seizoen.** Verzuim piekt in de winter; vergelijkingen gebeuren daarom met hetzelfde
  kwartaal een jaar eerder of met een gemiddelde over vier kwartalen.
- **Openbare gegevens volstaan als benchmark.** Het project neemt aan dat landelijke
  cijfers per sector en grootteklasse een bruikbare referentie zijn naast de eigen
  portefeuille; die aanname moet de verzekeraar zelf toetsen.

## 2. Eisenpakket

De volledige eisen, elk met prioriteit, status en de test die ze aantoont, staan in de
repository ([docs/requirements.md](requirements.md)). Dit hoofdstuk geeft de hoofdlijnen.

### 2.1 Datatoeleveranciers, ontwikkelaars en gebruikers

| Rol | Wie | Behoefte of bijdrage |
|---|---|---|
| Datatoeleverancier | **CBS**: verzuim (80072NED per kwartaal; 86009NED per jaar, met 95%-intervallen), aantallen bedrijven (81589NED) en de omzettabel SBI 2008 naar 2025 | openbaar (CC BY 4.0), opgehaald via de OData-API; geen afspraken over beschikbaarheid |
| Datatoeleverancier | **KVK**: open dataset basisbedrijfsgegevens (alleen BV's en NV's, zonder namen of adressen) | een zip-bestand, door een medewerker gedownload; hergebruik voor het herleiden van bedrijven is niet toegestaan |
| Ontwikkelaar en beheerder | **data engineer** (in dit project ik; bij de verzekeraar het datateam) | bouwt en onderhoudt de pijplijn, laadt maandelijks het KVK-bestand, volgt fouten en waarschuwingen op |
| Directe gebruiker | **data-analist** | vindt de risico's per SBI-sector en grootteklasse en beoordeelt of een verschil echt is |
| Indirecte gebruikers | **manager** van de analist; **risicomanagement**; **accountmanagers** van werkgevers | de manager beslist wat actie verdient; risicomanagement bewaakt de portefeuille; accountmanagers adviseren werkgevers over preventie |
| Betrokken bij gebruik | **functionaris gegevensbescherming** en **informatiebeveiliging** | zekerheid dat geen persoonsgegevens worden verwerkt; zeggenschap voordat interne gegevens worden gekoppeld |

De keten is daarmee: de analist vindt een risico, de manager besluit, en de bevinding gaat
naar risicomanagement of naar de accountmanagers.

### 2.2 Technische en organisatorische eisen

De eisen zijn ingedeeld volgens MoSCoW (*must, should, could*). Er zijn 19 functionele
eisen (wat het systeem moet doen) en 27 niet-functionele eisen (hoe goed). De belangrijkste:

| Soort | Eis (selectie) |
|---|---|
| Functioneel | alleen nieuwe gegevens ophalen; een herziene voorlopige periode vervangt de oude rijen; elke batch controleren vóór het wegschrijven en afgekeurde batches in quarantaine zetten |
| Functioneel | KVK-sectoren vertalen naar SBI 2008; twijfelgevallen markeren in plaats van gokken |
| Functioneel | per sector en grootteklasse een **risico-index** met relatief risico, bandbreedte, oordeel en trend; voorlopige cijfers overal gemarkeerd, met de keuze "alleen definitieve cijfers" |
| Functioneel | elk getal herleidbaar: welke run het maakte, welke invoerversies, uit welke bronkolom |
| Betrouwbaarheid | elke stap is veilig te herhalen; een mislukte run laat de gepubliceerde tabellen ongemoeid; foute gegevens bereiken het dashboard niet |
| Prestatie en schaalbaarheid | draait op één gewone machine; het geheugen groeit niet mee met het aantal bewaarde KVK-momentopnamen |
| Beveiliging en privacy | geen persoonsgegevens; KVK-groepen onder de 10 bedrijven verborgen; geen geheimen in de code; alleen bereikbaar vanaf de eigen machine |
| Onderhoudbaarheid | alle instellingen in één bestand; geautomatiseerde tests bij elke wijziging; dezelfde pakketversies overal |
| Uitlegbaarheid | het risicomodel is een *white box*: elk getal is met de hand na te rekenen en in woorden uitgelegd |

Daarnaast zijn er zes **organisatorische eisen**, waaronder: een analist die de
SBI-indeling en foutmarges kan lezen; *human in command* (mensen nemen de beslissingen
over premies, acceptatie en advies); een eigenaar van het platform die fouten opvolgt en
maandelijks het KVK-bestand laadt; en betrokkenheid van de functionaris
gegevensbescherming vóórdat interne gegevens worden gekoppeld.

**Stand van zaken:** alle *must*-eisen zijn gerealiseerd en aangetoond met tests of
metingen. Open staan twee lagere eisen: meldingen per e-mail of chat bij fouten (*could*)
en een standaardwachtwoord van de database met de rungeschiedenis van Dagster (*should*).
Beide zijn bewust open gelaten voor dit prototype en worden in het clouddesign opgelost.

### 2.3 Randvoorwaarden

De resultaten zijn alleen bruikbaar onder deze voorwaarden:

1. De cijfers beschrijven **werknemers**; voor zelfstandigen zijn ze een benadering.
2. De bandbreedte van de risico-index toont **stabiliteit** over acht kwartalen, geen
   statistische zekerheid; alleen de enquête (86009NED) geeft echte 95%-intervallen.
3. **Groepen, geen individuen:** nooit één werkgever of verzekerde beoordelen op basis van
   een sectorcijfer.
4. **Samenhang, geen oorzaak.**
5. **Alleen openbare gegevens.** Koppelen aan eigen polis- of schadegegevens vraagt eerst
   een DPIA en de instemming van de functionaris gegevensbescherming (gezondheidsgegevens,
   AVG artikel 9).
6. **Prototype-infrastructuur.** Productie vraagt de cloudomgeving uit het clouddesign.

## 3. Conceptuele benadering

### 3.1 Het data- en AI-engineeringcanvas

Figuur 1 vult het canvas uit de colleges in voor dit project: van de eisen en de bronnen
links, via de levenscyclus in het midden, naar het gebruik rechts.

```mermaid
flowchart TB
  REQ["<b>Eisen</b>: 19 functioneel, 27 niet-functioneel, 6 organisatorisch"]
  subgraph BRON["Bronnen: acquisitie en voorbereiding"]
    direction LR
    S1[("CBS verzuim<br/>80072, 86009")]
    S2[("CBS bedrijven<br/>81589")]
    S3[("CBS omzettabel<br/>SBI 2008-2025")]
    S4[("KVK open data<br/>BV / NV")]
    S1 ~~~ S2 ~~~ S3 ~~~ S4
  end
  subgraph CYCLUS["Levenscyclus, workflow: Dagster"]
    direction LR
    I["Ingestie<br/>bronze"] --> T["Transformatie<br/>silver"] --> SV["Serving<br/>gold, dashboard"]
    MD["Modelontwerp<br/>risico-index"] --> MI["Modelintegratie<br/>CBS+KVK, LLM"] --> DM["Deployment,<br/>monitoring"]
  end
  OPS["<b>Opslag</b>: Delta Lake, bronze / silver / gold<br/><b>Infrastructuur</b>: lokaal of Docker, alleen 127.0.0.1; clouddesign Azure"]
  subgraph GEBRUIK["Gebruik en evaluatie"]
    direction LR
    U1["Data-analist"] --> U2["Manager"]
    U2 --> U3["Risicomanagement"]
    U2 --> U4["Accountmanagers"]
  end
  REQ --> BRON --> CYCLUS --> GEBRUIK
  CYCLUS --- OPS
```

*Figuur 1. Het canvas voor dit project.*

| Canvaselement | Invulling |
|---|---|
| Eisen | de eisen uit hoofdstuk 2, elk met een test of meting als bewijs |
| Bronnen, acquisitie en voorbereiding | vier openbare bronnen; CBS via de API (*pull*, maandelijks), KVK en de omzettabel als bestand |
| Workflow | Dagster: schema's, automatische vervolgstappen na nieuwe gegevens, blokkerende controles tussen de lagen |
| Levenscyclus | alle zes stappen; per stap een README in de repository met een *proof of working* |
| Opslag | Delta Lake in drie lagen (*medallion*): bronze zoals ontvangen, silver opgeschoond, gold klaar voor gebruik |
| Veilige infrastructuur | alleen bereikbaar vanaf de eigen machine; clouddesign voor Azure (5.3) |
| Gebruik en evaluatie | analist, via de manager naar risicomanagement en accountmanagers (2.1) |

### 3.2 Data-acquisitie en -voorbereiding

De gegevens worden **getrokken** (*pull*): het CBS publiceert geen meldingen, dus de
pijplijn vraagt maandelijks per tabel welke perioden er zijn en haalt alleen op wat nog
ontbreekt. Elk verzoek krijgt een sleutel die de periode en de CBS-status (voorlopig of
definitief) bevat. Wordt een voorlopige periode herzien, dan verandert de sleutel en
vervangt de nieuwe versie de oude rijen. Zo wordt niets dubbel opgevraagd of opgeslagen.

Voorbereiding gebeurt in twee stappen. **Bronze** bewaart elk record precies zoals
ontvangen (als tekst én als kolom per veld), met herkomst en tijdstip. Elke batch wordt
vóór het wegschrijven gecontroleerd tegen de metadata van de tabel zelf; een afgekeurde
batch gaat met een rapport in quarantaine en wordt de volgende keer opnieuw geprobeerd.
**Silver** geeft de codes betekenis, zet de typen goed en verwijdert de opvulspaties van
het CBS. Bijzondere gevallen worden **gemarkeerd in plaats van opgelost**: een onbekende
code, een bedrijf met twee hoofdactiviteiten of een code die in beide SBI-versies bestaat,
blijft staan met een vlag die uitlegt wat er bijzonder aan is. Zo maakt de pijplijn geen
aannames die de gebruiker niet kan zien.

### 3.3 Modelontwerp en trainingsaanpak

Het project heeft twee soorten modellen. Het **datamodel** in silver is een
sterschema-achtige opzet van dimensies (periode, sector, grootteklasse,
enquêtemaat) en feiten (verzuim, enquête, aantallen bedrijven). Daarop is het
**kwantitatieve model** gebouwd: de risico-index per sector en grootteklasse
(paragraaf 4.2 beschrijft de berekening).

Voor de risico-index is bewust gekozen voor een *white-box*-model van eenvoudige
rekenregels, en niet voor machine learning:

- **de vraag is beschrijvend:** waar is het risico hoger en stijgt het? Er wordt niets
  voorspeld over individuen;
- **er is weinig data:** 26 kwartalen voor zo'n 38 groepen, te weinig om een model
  betrouwbaar te trainen en te valideren;
- **uitlegbaarheid en verantwoording:** de analist moet elk getal aan een manager kunnen
  uitleggen. Dat sluit aan bij de aanbeveling uit de colleges om voor verantwoording
  regels te gebruiken die mensen kunnen controleren (De Bruijn, Janssen & Warnier, 2022).

Er is daarom geen training in de gebruikelijke zin. Wat er wel is, is **kalibratie en
validatie**: de parameters (een venster van acht kwartalen, een trenddrempel van 0,05 per
jaar) staan in één configuratiebestand, tests op gegevens met een vooraf bekend
antwoord bewijzen dat de berekening klopt, en een terugtoets (5.1) toetst de oordelen.

### 3.4 Systeemintegratie

Drie integraties maken van losse bronnen één systeem:

1. **CBS en KVK via de omzettabel.** De KVK registreert bedrijven in SBI 2025, het CBS
   publiceert in SBI 2008. Via de omzettabel worden KVK-bedrijven aan CBS-sectoren
   gekoppeld; gevallen die de tabel niet eenduidig kan vertalen, worden gemarkeerd.
2. **Verzuim en aantallen bedrijven.** De risico-index koppelt het verzuim aan het aantal
   bedrijven per sector, waaronder bedrijven van zelfstandigen, zodat een risico kan
   worden gewogen naar omvang.
3. **Een taalmodel in de ingestie.** Een lokaal taalmodel (via Ollama) helpt de
   medewerker het KVK-bestand te vinden en te controleren, maar kan zelf niets laden:
   controle en laden zijn gewone code, en pas na een bevestiging door de medewerker wordt
   er geschreven (*human in the loop*).

De onderdelen zijn **los gekoppeld**: ze delen alleen gegevens via de lakehouse, en
Dagster start een laag pas als de laag eronder haar controles heeft doorstaan.

## 4. Implementatie

### 4.1 Gebruikte methoden en tools

Bij elke keuze is gekeken naar wat past bij de omvang (ongeveer 120 MB, met ongeveer
300 MB groei per jaar) en bij de eisen, niet naar wat het zwaarste is.

| Tool | Waarvoor | Waarom deze, en niet het alternatief |
|---|---|---|
| **Delta Lake** via delta-rs (Python) | opslag van alle lagen | transacties, versies en een open formaat, zonder Spark of databaseserver; Spark is bedoeld voor clusters en terabytes |
| **pandas** (met pyarrow) | transformaties | ruim voldoende bij deze omvang; Polars is overwogen voor KVK, maar een incrementele opzet loste het geheugenprobleem beter op (4.4) |
| **Dagster** | workflow | werkt met *assets* en controles per laag, start een laag alleen na nieuwe gegevens en geslaagde controles, en toont herkomst per kolom; een eenvoudige planner (cron) kan dat niet |
| **Streamlit** met Altair | dashboard | in Python, dus testbaar met dezelfde tests als de pijplijn, en gratis; Power BI is een optie voor later (clouddesign) |
| **Docker Compose** | uitrol | dezelfde omgeving op elke machine met één commando |
| **pytest** en **GitHub Actions** | testen | tests bij elke wijziging, op een schone machine met Python 3.12 |
| **Ollama** met een lokaal taalmodel | KVK-intake | draait op de eigen machine: er gaat niets naar een externe dienst |

### 4.2 Toepassingen: het dashboard en de risico-index

Het **dashboard** is gebouwd voor de data-analist en heeft zeven pagina's: een overzicht,
de risico-index, sectoren, grootteklassen, "achter de cijfers" (wat verschilt van landelijk
buiten de foutmarge), context (aantallen bedrijven) en een datawoordenboek. Op elke pagina
staan de nieuwste periode, of die voorlopig is, de datum van de gegevens en de bron.

De **risico-index** rekent per sector en grootteklasse:

| Uitkomst | Berekening |
|---|---|
| relatief risico | verzuim van de groep over de laatste vier kwartalen ÷ het landelijk verzuim over dezelfde kwartalen; 1,00 is landelijk |
| bandbreedte | het laagste en hoogste relatieve risico per kwartaal over de laatste acht kwartalen |
| oordeel | bandbreedte geheel boven 1: *hoger*; geheel onder 1: *lager*; anders *rond landelijk* |
| trend | helling van een rechte lijn door de acht kwartaalwaarden, per jaar; boven +0,05 *stijgend*, onder -0,05 *dalend* |
| omvang | aantal bedrijven, waarvan door natuurlijke personen (zelfstandigen) |
| toelichting | één zin die de rij in woorden uitlegt |

Doordat elk kwartaal wordt gedeeld door het landelijk cijfer van datzelfde kwartaal, valt
het seizoenseffect weg en zijn kwartalen direct vergelijkbaar. De index bestaat in twee
varianten: met alle cijfers en met alleen definitieve cijfers.

Voor de **data engineer** tonen een overzicht en een viewer elke tabel en versie, met
problemen, waarschuwingen en datakwaliteitsstatistieken.

### 4.3 Testen en validatie

**Hoe.** Er zijn **425 geautomatiseerde tests** (pytest), van vier soorten:

- **eenheidstests** op de logica (codes ontleden, controles, de risico-index) met kleine,
  zelfgemaakte gegevens waarvan het juiste antwoord vooraf bekend is;
- **integratietests** op echte Delta-tabellen in een tijdelijke map: schrijven,
  herschrijven, een run die halverwege stopt, opnieuw draaien;
- **paginatests:** elke dashboardpagina wordt zonder browser uitgevoerd;
- **workflowtests:** Dagster voert de stappen uit met de controles ertussen.

Lokaal start één commando (`pytest`) ze allemaal. Bij elke wijziging draaien ze ook in
**GitHub Actions**, op een schone Ubuntu- en Windows-machine met de exacte pakketversies,
gevolgd door een codecontrole (linter) en het bouwen van de Docker-image. Eén extra test
roept de echte CBS-API aan en draait alleen op verzoek.

**Uitslag** (laatste controle, 18 december 2026): alle 425 tests geslaagd, lokaal in ruim
een minuut, en de laatste runs in GitHub Actions zijn geslaagd. Onderweg vond CI een echte
fout (pandas 3 in een nieuwe installatie); sindsdien liggen de versies vast.

Aanvullend gevalideerd:

1. **Opzettelijk gebroken code:** bij belangrijke tests is de code expres kapotgemaakt; de
   test merkte dat telkens op.
2. **Vergelijken op de echte gegevens:** na grote wijzigingen bleven de resultaten
   identiek, bijvoorbeeld alle 1.921.911 KVK-rijen na de incrementele opzet.
3. **Controles in de pijplijn:** elke batch en elke laag wordt gecontroleerd (unieke
   sleutels, sleutels die in hun dimensie bestaan) voordat de volgende laag wordt gebouwd.

### 4.4 Deployment en monitoring

**Uitrol.** Het project draait lokaal of met Docker Compose (Dagster, het dashboard en een
database voor de rungeschiedenis).

**Workflow.** Dagster haalt op de eerste van de maand de CBS-gegevens op. Is er niets
nieuws, dan gebeurt er verder niets; anders worden silver en gold opnieuw gebouwd, maar
alleen als de controles van de laag eronder zijn geslaagd. Het KVK-bestand wordt door een
medewerker geladen. Er schrijft nooit meer dan één run tegelijk, en maandelijks onderhoud
ruimt op volgens vaste bewaartermijnen.

**Monitoring.** Mislukte runs en controles zijn zichtbaar in Dagster; versheidscontroles
waarschuwen als een bron te oud is of door het CBS is gestopt.

**Prestaties.** Silver en gold samen bouwen in ongeveer een halve minuut. Silver verwerkt
alleen de nieuwste KVK-upload (1,9 miljoen rijen), dus het geheugen groeit niet mee met
het aantal bewaarde uploads (gemeten: 1,5 GB piek).

### 4.5 Data provenance en uitlegbaarheid

**Herkomst en logging.** Elk getal is terug te volgen tot de bron:

1. elke rij in silver en gold draagt het nummer van de run die haar maakte;
2. het **runlog** legt per run vast: begin- en eindtijd, de codeversie (git-commit), welke
   versie van elke invoertabel is gelezen, de uitkomst en bij een fout de foutmelding;
3. bronze bewaart elk record precies zoals ontvangen, met de ophaalbatch; een afgekeurde
   batch gaat in quarantaine met een rapport, en wie een KVK-bestand liet laden, staat in
   het uploadlog;
4. voor elk van de 264 kolommen in silver en gold is vastgelegd uit welke kolommen eronder
   ze komen en wat ermee gebeurt. Een test faalt zodra een nieuwe kolom geen herkomst
   heeft. Dit is te volgen in een interactieve verkenner, in documentatie en in Dagster.

Dagster bewaart daarnaast van elke run de logregels en de uitkomst van elke controle.

**Uitlegbaarheid.** De risico-index is met de hand na te rekenen en geeft per rij een
toelichting in woorden. Bijzondere gevallen zijn gemarkeerd, voorlopige cijfers zijn
overal herkenbaar, en de enquêtecijfers tonen hun 95%-interval. Zo kan de analist bij elk
getal zeggen waar het vandaan komt en hoe zeker het is.

## 5. Evaluatie

### 5.1 Resultaten en hun betekenis

**Sectoren.** Over de laatste vier kwartalen (tot en met het derde kwartaal van 2026) ligt
het verzuim in 5 van de 19 SBI-secties duidelijk boven landelijk (5,5%), in alle acht
kwartalen. De gezondheids- en welzijnszorg springt eruit met een relatief risico van 1,41
(7,8%), gevolgd door water en afval (1,23), openbaar bestuur (1,18), vervoer en opslag
(1,16) en industrie (1,15). Het laagst zijn horeca (0,60), landbouw (0,62) en
specialistische zakelijke dienstverlening (0,64). Alleen "delfstoffenwinning" stijgt
(+0,05 per jaar), al ligt die sectie nog rond landelijk.

**Wat erachter zit.** De jaarenquête van 2025 laat voor de zorg zien waaróm het risico hoger
is, en dat is relevant voor een inkomensverzekeraar: meer werknemers verzuimen (54,3% tegen
50,7%), het verzuim duurt langer (19,4 tegen 17,3 dagen) en is vaker werkgerelateerd (27,5% tegen 22,5%), met als
opvallendste redenen besmetting op het werk (28,7% tegen 14,0%) en emotioneel zwaar werk.
Tegelijk liggen 42 van de 65 enquêtematen voor de zorg binnen de foutmarge: niet elk
verschil is echt.

**Bedrijfsgrootte.** Het verzuim stijgt met de grootte: kleine bedrijven (1 tot 10
werkzame personen) zitten op 0,48 van landelijk, grote (100 of meer) op 1,16. De enquête
bevestigt het patroon: het aandeel werknemers dat verzuimt, loopt op van 33,8% bij 1 tot 5
werknemers tot ongeveer 53% vanaf 50 werknemers.

**Kritische kanttekeningen.** De cijfers zijn betrouwbaar als beschrijving, maar beperkt als
verklaring:

- **Samenstelling, geen oorzaak.** Sectoren verschillen in leeftijd, geslacht en soort
  werk van hun werknemers. Het hogere risico van de zorg kan voor een deel daaruit
  voortkomen; de gegevens kunnen dat niet scheiden.
- **Het grootte-effect is niet eenduidig.** Kleine bedrijven verzuimen minder, maar of dat
  komt door het werk, door doorwerken bij ziekte of door hoe verzuim wordt geregistreerd,
  blijkt niet uit de cijfers.
- **Het oordeel houdt stand, de trend voorspelt niet.** Een terugtoets over 13 eerdere
  kwartalen (494 combinaties, alleen definitieve cijfers): een sector die *hoger* of
  *lager* scoorde, lag een jaar later steeds nog aan dezelfde kant van landelijk; alle
  missers vallen in *rond landelijk*. Een stijgende trend zette zich niet vaker voort dan
  een stabiele (44% tegen 45%). Een trend is een aanleiding om te kijken, geen
  voorspelling.
- **Datakwaliteit KVK.** Bij 90% van de actieve bedrijven is de sector eenduidig; de rest
  is gemarkeerd. De 381.513 identieke rijen zijn bewaard: zonder KVK-nummer is niet vast te
  stellen of het dubbelingen zijn.

Voor de verzekeraar betekent dit: de index wijst betrouwbaar aan *waar* het risico hoger
ligt, en de enquête geeft aanknopingspunten voor preventie. *Waarom*
een sector hoger ligt en wat dat voor één werkgever betekent, vraagt het eigen oordeel van
analist en accountmanager.

### 5.2 Verwachte voordelen en risico's

**Voordelen voor de bedrijfsvoering.**

- **Risicomanagement:** een onafhankelijke, privacyvrije benchmark van de hele markt naast
  de eigen portefeuille, elk kwartaal bijgewerkt, zodat stijgend verzuim in een sector
  zichtbaar is vóórdat het in de schadelast blijkt.
- **Accountmanagers:** onderbouwing voor preventiegesprekken met werkgevers, inclusief de
  redenen achter het verzuim in hun sector.
- **Productontwikkeling:** het aantal bedrijven en zelfstandigen per sector toont hoe groot
  een doelgroep is.
- **Efficiëntie en vertrouwen:** wat handwerk was, gebeurt maandelijks automatisch en
  gecontroleerd, en elk getal is herleidbaar.

**Risico's.** Het risicoregister (in de repository: R1 tot en met R18) laat zien dat de
grootste risico's niet in de gegevens zitten, maar in het **gebruik** ervan:

- een sectorcijfer gebruiken om één werkgever te beoordelen (*ecological fallacy*);
- werknemerscijfers zonder meer toepassen op producten voor zelfstandigen;
- premiedifferentiatie naar sector die indirect een beschermde groep benadeelt (de zorg
  heeft bijvoorbeeld vooral vrouwelijke werknemers). Dat moet compliance beoordelen
  voordat de index invloed krijgt op premies.

Technisch staat de back-up van de KVK-historie nog op dezelfde schijf als de gegevens.

### 5.3 Onderhoud, privacy en beveiliging

**Onderhoud: wie.** Het systeem draait maandelijks automatisch; het handwerk is het
KVK-bestand laden en fouten opvolgen. Bij de verzekeraar hoort dat bij één eigenaar in het
datateam. Hoeveel tijd het kost, is nog niet bekend. Daarom adviseer ik een **pilot** van
enkele maandelijkse runs, waarin het datateam de werkelijke uren, kosten en het gebruik
door analisten meet vóór een besluit over productie.

**Onderhoud: kosten.** Lokaal zijn er geen licentie- of gegevenskosten: alle software is
open source en de bronnen zijn gratis. Voor Azure komt het clouddesign op **€100 tot €250
per maand** (lijstprijzen West-Europa, december 2026; Microsoft, 2026), vooral afhankelijk
van of diensten buiten werktijd uitschakelen; een budget waarschuwt bij overschrijding.
Onderhoud is vastgelegd in een README per fase, een instructiebestand en de tests.

**Beveiliging.** Er worden geen persoonsgegevens van verzekerden verwerkt. Wel is een
bedrijf op rijniveau herleidbaar (851.804 van de 1,9 miljoen bedrijven zijn uniek op
regio, SBI-code en startdatum); het dashboard toont daarom alleen aantallen, met groepen
onder de tien verborgen. Verder: de diensten zijn alleen bereikbaar vanaf de eigen machine,
containers draaien zonder beheerdersrechten, geheimen staan niet in de code, en
gebruikersnamen in logs worden na een vaste termijn verwijderd. GitHub controleert
wekelijks alle pakketten en de Docker-image op bekende kwetsbaarheden; dat vond er twee
keer (oktober en december 2026), beide binnen enkele dagen opgelost. Het clouddesign voegt
inloggen, rollen en een kluis voor geheimen toe. Details staan in
[docs/privacy_and_risks.md](privacy_and_risks.md).

**Lock-in.** Bewust beperkt: open formaten (Delta Lake, Parquet), open-source tools en
standaardcontainers. Naar een andere cloud gaan vraagt nieuwe infrastructuurcode, geen
nieuwe pijplijn. De echte afhankelijkheden zijn de bronnen (stopt het CBS een tabel of
wijzigt KVK zijn bestand, dan moet de pijplijn mee; de controles signaleren dat) en één
beheerder, wat de overdracht aan het datateam oplost.

### 5.4 Gebruik van generatieve AI

Het project is gebouwd met Claude (Anthropic) als ontwikkelassistent: eerst voor een
projectopzet, daarna, via Claude Code in VS Code, voor code, tests, documentatie en
analyses. Dat is in de repository transparant vastgelegd: alle commits, op de
plaatshouder van GitHub na, vermelden Claude als co-auteur, en een apart document beschrijft de werkwijze
([docs/genai_use.md](genai_use.md)).

**Werkwijze.** Ik nam de beslissingen, zoals bijzondere gevallen markeren in plaats van
aannames doen en de vraag of de oplossing schaalt; de assistent stelde opties voor, bouwde
en testte.

**Voordelen:** meer omvang en grondigheid dan anders haalbaar was, en uitleg op de eigen
code. **Risico's:** generatieve AI kan stellig iets beweren wat niet klopt. Dat gebeurde ook: zo werden testen in GitHub
Actions als gedaan afgevinkt terwijl ze nog nooit hadden gedraaid, en werd een functie in
Dagster beschreven die in de gratis versie niet bestaat. Beide zijn ontdekt en
gecorrigeerd, onder meer door de vraag "hoe heb je dat getest?". Daarom is niets op
vertrouwen aangenomen: tests, metingen op de echte gegevens en controles tegen de bron.
Gegevens van de verzekeraar zijn nooit met de assistent gedeeld.

**Eigen reflectie.** Ik had eerder met AI-chatbots gewerkt, maar nooit met een assistent
die mijn vragen direct in de code verwerkt. Daardoor ging bouwen zo veel sneller dat het
project, hoewel groot voor deze opdracht, niet zo voelde. Zonder Claude was het resultaat
zeker veel kleiner geweest.

Ik heb dingen geleerd die ik nog nooit had gedaan. Ik heb zelf een AI-agent gebouwd: klein,
maar hij doet zijn taak goed en laadt pas na mijn bevestiging. En ik heb met Docker leren
werken: een image bouwen en met een docker-compose-bestand meerdere diensten samen laten
draaien, zodat mijn werk ook op andere machines werkt.

Mijn rol veranderde daardoor: ik voelde me meer een manager dan een programmeur. Ik besliste
en controleerde, en heb het werk vaak nagelopen. De assistent kon stellig iets beweren wat
niet klopte, maar loste gevonden fouten ook op. De verantwoordelijkheid voor het resultaat
bleef bij mij.

De gegevens kan ik in mijn werk goed gebruiken: het risicoprofiel van de sector en
grootteklasse van een werkgever is een vertrekpunt voor een strategie om het verzuim
samen terug te dringen.

Een volgende keer zou ik een vast raamwerk gebruiken, zoals GitHub Spec Kit, in plaats van
te bouwen op mijn eigen ervaring. Ik werkte al vergelijkbaar, met eisen, een ontwerp en een
takenlijst, maar die ontstonden gaandeweg. Een raamwerk zorgt dat je niets vergeet en
dwingt om vooraf vast te leggen hoe je het resultaat toetst.

## 6. Conclusies en aanbevelingen

### 6.1 Conclusies

**Hoofdvraag.** Zowel sector als bedrijfsgrootte gaan duidelijk samen met hoger verzuim.
De antwoorden op de deelvragen:

1. **Hoogste en laagste sectoren:** de zorg ligt 41% boven landelijk, horeca en landbouw
   ongeveer 40% eronder; vijf van de negentien secties liggen in elk kwartaal boven
   landelijk.
2. **Bedrijfsgrootte:** het verzuim stijgt met de grootte, van ongeveer de helft van
   landelijk bij kleine bedrijven tot 16% erboven bij grote.
3. **Stabiliteit:** de niveaus zijn stabiel en hielden in een terugtoets een jaar later
   stand; de trend beschrijft het verleden en voorspelt niet.
4. **Wat erachter zit:** in de zorg verzuimen meer mensen, langer en vaker door het werk,
   vooral door besmetting en emotioneel zwaar werk.
5. **Echt of toeval:** voor de zorg wijken 23 van de 65 enquêtematen buiten de foutmarge
   af van landelijk; de rest niet. De index toont de stabiliteit per sector.
6. **Omvang:** per sector is het aantal bedrijven bekend, ook het aandeel zelfstandigen
   (in de zorg 87% van ruim 233.000 bedrijven), wat de cijfers bruikbaar maakt voor
   producten voor zelfstandigen, met de kanttekening dat het verzuim dat van werknemers is.

Als dataproduct voldoet de oplossing aan alle *must*-eisen: zij haalt de gegevens
automatisch en zonder dubbelingen op, controleert ze op elke laag, maakt elk getal
herleidbaar en uitlegbaar, en is aangetoond met 425 tests. Daarmee verschuift het werken
met deze cijfers van incidenteel handwerk naar een herhaalbaar en gecontroleerd proces.

### 6.2 Aanbevelingen

**Voor de organisatie:**

1. Gebruik de risico-index als **externe benchmark naast de eigen cijfers**, niet als
   vervanging, en altijd op groepsniveau.
2. **Instrueer analisten en accountmanagers** over de randvoorwaarden: werknemers geen
   zelfstandigen, samenhang geen oorzaak, en een trend niet als voorspelling lezen.
3. Laat **compliance** beoordelen of premiedifferentiatie naar sector indirect een groep
   benadeelt, vóórdat de index invloed krijgt op premies.
4. Koppel de cijfers pas aan eigen schadegegevens **na een DPIA**, in een aparte, strenger
   beveiligde omgeving.
5. Begin met een **pilot** van enkele maandelijkse runs bij het datateam en meet de uren,
   kosten en het gebruik vóór een besluit over productie.

**Technisch, in volgorde:**

1. De **back-up** naar een andere schijf of de cloud verplaatsen.
2. De stap naar **Azure** volgens het clouddesign, met inloggen via Entra ID, geheimen in
   Key Vault en **meldingen** bij fouten.

---

## Bijlagen

### A. Literatuur en bronnen

- Bruijn, H. de, Janssen, M., & Warnier, M. (2022). The perils and pitfalls of explainable
  AI: Strategies for explaining algorithmic decision-making in government. *Government
  Information Quarterly*.
- Reis, J., & Housley, M. (2022). *Fundamentals of data engineering*. O'Reilly Media.
- CBS StatLine, tabellen 80072NED, 86009NED en 81589NED, en de omzettabel
  SBI 2008–SBI 2025 (CC BY 4.0).
- KVK, open dataset basisbedrijfsgegevens (CC BY 4.0).
- Microsoft (2026). *Azure Retail Prices API*, West-Europa, geraadpleegd 18 december 2026.
  <https://prices.azure.com/api/retail/prices>. Berekening: `docs/cloud_design.md`, §9.

### B. Documenten in de repository

| Document | Inhoud |
|---|---|
| `README.md` | wat het project doet, de zes fasen met elk een README, en hoe het te draaien |
| `INSTRUCTIONS.md` | alle commando's, voor het hele project of een deel |
| `docs/PROJECT.md` | het ontwerp en de keuzes |
| `docs/requirements.md` | alle eisen met prioriteit, status en bewijs |
| `docs/cloud_design.md` | het clouddesign voor Azure (niet gebouwd) |
| `docs/privacy_and_risks.md` | AVG-beoordeling en risicoregister |
| `docs/genai_use.md` | gebruik van generatieve AI |
| `docs/bronze_to_silver.md`, `docs/lineage.md`, `docs/lineage_explorer.html` | herkomst van elke kolom |
