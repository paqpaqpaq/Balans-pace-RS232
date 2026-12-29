# PACE BMS RS232 Monitor

Een Python-monitor voor drie PACE LiFePO4-BMS'en met elk een eigen RS232-USB-kabel. Het programma leest de packs live uit, publiceert de waarden via MQTT met Home Assistant Discovery en biedt een lokale webportal voor monitoring, historie, diagnose en het lezen of schrijven van ondersteunde parameters.



<img width="1623" height="1206" alt="dashboard_webportal" src="https://github.com/user-attachments/assets/a0dbbc29-98db-434c-9926-8b8aa98970b6" />

Deze versie is ontwikkeld en getest met drie PACE-BMS'en die zichzelf identificeren als:

```text
P16S200A-31280-1.30C
```

Andere P16S200A-uitvoeringen gebruiken soms dezelfde protocolfamilie, maar kunnen andere offsets, functies of elektrische eigenschappen hebben. Controleer daarom eerst alle uitlezingen voordat je parameters schrijft.

## Functies

- Live uitlezen van BMS1, BMS2 en BMS3 via drie afzonderlijke RS232-kabels.
- Automatisch opnieuw verbinden wanneer een USB-adapter wordt losgenomen of na een reboot een ander `ttyUSB`-nummer krijgt.
- Controle van het fysieke BMS-adres voordat parameteropdrachten worden uitgevoerd.
- MQTT-statusberichten en Home Assistant MQTT Discovery.
- Webportal met SOC-, stroom- en spanningsgrafieken over de laatste twee uur.
- Persistente SQLite-historie die service-restarts en reboots overleeft.
- JSON-export van alle aanwezige gebeurtenissen, de laatste 1, 6, 12 of 24 uur, vandaag, gisteren of een zelfgekozen periode.
- Celspanningen, hoogste en laagste cel, celdelta, temperaturen, MOSFET-status, waarschuwingen en beveiligingen.
- Werkelijke balanceerbits voor cellen C01 tot en met C16.
- Eigen coulombtelling per pack met een vaste, instelbare capaciteit, onafhankelijk van de SOC en FCC van het BMS.
- Maximale celdelta per dag, alleen voor dagen waarop de accu echt vol of echt leeg was, met het SOC-verloop op de achtergrond.
- In alle grafieken een vakje met de bijbehorende gegevens bij aanwijzen of tikken.
- SOC-grafiek van 24, 48 of 72 uur als PNG downloaden.
- Parameterpanelen per BMS voor onder meer OV, UV, balanceren, slaapinstellingen, temperaturen, full-charge/SOC en de BMS-klok.
- Instellingen worden na schrijven opnieuw gelezen en gecontroleerd.

## Wat de statusweergave betekent

De gebruikte 39-byte `0x44`-statusindeling is:

| Byte | Betekenis |
|---:|---|
| 29 | Protection 1 |
| 30 | Protection 2; bit `0x80` wordt door deze BMS als volstatus gebruikt |
| 31 | Instructions/system; bit `0x20` volgt de laadstatus |
| 32 | Control/configuratie, alleen diagnostisch gebruikt |
| 33 | Fault-status, raw/diagnostisch behandeld |
| 34 | Balanceerbits C01–C08 |
| 35 | Balanceerbits C09–C16 |
| 36 | Warning 1 |
| 37 | Warning 2 |
| 38 | Extra firmwarebyte |

De balanceerbits geven aan welke cellen de BMS als balancerend rapporteert. Ze bewijzen niet of de hardware actief of passief balanceert. De BMS kan deze bits ook bij 0 A en na de volmelding blijven zetten.

<img width="800" height="397" alt="balancing" src="https://github.com/user-attachments/assets/a4128819-50fb-471a-9191-e11b986b7378" />

De portal toont geen berekende CAN Charge Current Limit. De eerder onderzochte instruction/control-bits volgden de numerieke CCL-stappen niet betrouwbaar. De lokale stroombegrenzer en de via CAN gerapporteerde CCL moeten daarom als afzonderlijke functies worden beschouwd.

Een volmelding en een FCC-wijziging zijn afzonderlijke gebeurtenissen. Tijdens tests zijn zowel volmeldingen zonder FCC-wijziging als laadcycli met FCC-wijzigingen waargenomen. De precieze leervoorwaarden zijn onbekend. De portal toont FCC en cycli per BMS; FCC kan worden gelezen, maar niet geschreven.

## Eigen coulombtelling

Het programma telt per pack zelf de gemeten stroom op (Ah en kWh, laden en ontladen apart). De telling gebruikt een vaste capaciteit en niet de FCC van het BMS, omdat die kan verspringen.

- **Capaciteit:** standaard 330 Ah. Dat is een waarde voor één bepaalde installatie. Vul de capaciteit van je eigen packs in met `PACE_COULOMB_CAPACITY_AH`, of per pack in de portal onder *Eigen coulombtelling* (20–1000 Ah). Een waarde uit de portal gaat voor. Er wordt hiervoor niets naar het BMS geschreven.
- **IJken bij vol:** zodra het BMS de volmelding geeft, gaat de telling naar 100 %.
- **IJken bij leeg:** de telling gaat naar 5 % als de laagste cel bij lichte ontlading (3 A tot 0,15 C) op of onder 2,95 V komt en de telling daar al dicht bij lag.
- **Handmatig:** met de knop *Eigen telling gelijkzetten aan BMS-SOC*.
- Bij een onderbreking van meer dan tien seconden wordt niets bijgeschat. Meetgaten staan bij *Details* in het vak van de telling.

## Maximale celdelta

Het paneel *Maximale celdelta* toont per dag en per BMS de grootste celdelta, over 14 dagen, 45 dagen of alles. Een dag telt alleen als **alle drie** de packs echt leeg of echt vol waren:

| Gebied | Meting telt mee bij | Een dag loopt |
|---|---|---|
| Onderin | packspanning van 48,7 V of lager | van 12:00 tot 12:00, genoemd naar de begindag |
| Bovenin | packspanning van 56,4 V of hoger, of BMS-SOC van minstens 99,5 % bij minstens 56,0 V | van 00:00 tot 24:00 |

De grenzen gelden voor 16 LiFePO4-cellen in serie en staan in `DELTA_DAY_PACK` in `pace_mqtt.py`. Dagen worden ingedeeld in Nederlandse tijd. De delta hangt ook af van hoe diep de accu leeg of vol ging en van de stroom; daarom toont het vakje bij aanwijzen ook de celspanningen, packspanning, stroom en SOC.

De grijze lijn op de achtergrond is de gemiddelde BMS-SOC van de drie packs, per uur, met het laagste en hoogste punt van dat uur. Met *SOC tonen* zet je hem uit. Onder *Details per meting* staan de losse metingen, een CSV-download en het importeren van oude JSON-logs.

Na het bijwerken vult het programma de dagmaxima één keer op de achtergrond uit het bestaande celarchief. Het paneel toont dan een percentage; de metingen lopen door.

Oudere uurwaarden van de SOC zijn optioneel aan te vullen, bijvoorbeeld uit Home Assistant. Zet dan `pace_soc_hours.json` naast de database en herstart de service:

```json
{"start": 498000, "values": [55, 58, 61]}
```

`start` is de Unix-tijd van het eerste uur gedeeld door 3600; daarna volgt één waarde per uur. Eigen metingen worden hiermee nooit overschreven.

## V2.1: compacte instellingen

De bestaande SOC-, stroom- en spanningsgrafieken en BMS-kaarten blijven behouden. Instellingen staan per onderwerp naast elkaar voor BMS1, BMS2 en BMS3, zonder tabnavigatie of uitklapgroepen. Spanningsgrenzen staan eerst, gevolgd door volmelding/lage SOC, balanceren, laadstroom, temperatuur/energiestand/klok en communicatie. Pack-instellingen staan vóór celinstellingen, met herkenbare OV- en OVP-labels.

De laadstroominstellingen omvatten laad-overstroom en de lokale Charge Current Limiter. Dit is geen uitlezing van de numerieke CAN CCL. Protocolnamen worden leesbaar getoond waar de code bekend is. De spanningsdrempel bij Energiestand (Sleep) wordt niet als bewezen wekspanning aangeduid.

Tijdens schrijven en teruglezen verschijnt een bezigmelding en wordt verdere bediening tijdelijk geblokkeerd. Iedere schrijfknop blijft bij één BMS en één instellingengroep horen. De scrollpositie wordt na schrijven of lezen hersteld.

### Bestaande installatie bijwerken

Bewaar eerst een kopie van je huidige `pace_mqtt.py`. Stop `pace-bmsrs232`, vervang `/opt/pace-bms/pace_mqtt.py` door de nieuwe versie en start de service weer. Je bestaande `/etc/pace-bms.env` blijft staan: daarin staan je eigen USB-paden en eventuele MQTT-instellingen. Vernieuw daarna de browser.

```bash
sudo systemctl stop pace-bmsrs232
sudo cp /opt/pace-bms/pace_mqtt.py /opt/pace-bms/pace_mqtt.py.bak
# Plaats nu de nieuwe pace_mqtt.py in /opt/pace-bms/
sudo systemctl start pace-bmsrs232
```

Teruggaan: stop de service, zet de bewaarde `.bak` terug als `pace_mqtt.py` en start opnieuw. Het terugzetten van het programma draait zelf opgeslagen BMS-parameters niet terug. Deze versie ruimt oudere loggegevens op volgens bovenstaande bewaartermijnen; maak vooraf een kopie van de SQLite-database als je die oudere gegevens wilt bewaren.

## Benodigdheden

- Linux-computer of Raspberry Pi met Python 3.9 of nieuwer.
- Per aangesloten BMS een geschikte RS232-naar-USB-adapter en correcte PACE-kabel.
- Toegang tot de groep `dialout` voor seriële poorten.
- Optioneel: een MQTT-broker, bijvoorbeeld Mosquitto, en Home Assistant.

RS232 is elektrisch niet hetzelfde als TTL-UART of RS485. Gebruik de kabel en pinout die bij de BMS horen.

## USB-poorten bepalen

Sluit de adapters aan en zoek de stabiele paden:

```bash
ls -l /dev/serial/by-path/
```

Gebruik de volledige paden uit de linkerkolom. Paden onder `/dev/serial/by-path/` zijn betrouwbaarder dan `/dev/ttyUSB0`, omdat `ttyUSB`-nummers na losnemen of rebooten kunnen veranderen.

Noteer welk fysiek BMS-adres aan ieder pad zit. Deze versie verwacht:

| Logisch pack | Verwacht PACE-adres |
|---|---:|
| BMS1 | 1 |
| BMS2 | 2 |
| BMS3 | 3 |

De software controleert dat adres voordat zij de verbinding accepteert. Hierdoor wordt een schrijfopdracht niet stilzwijgend naar het verkeerde pack gestuurd.

## Installatie

Maak een eigen servicegebruiker en installatiemap:

```bash
sudo useradd --system --home /opt/pace-bms --shell /usr/sbin/nologin pace-bms
sudo usermod -aG dialout pace-bms
sudo mkdir -p /opt/pace-bms /var/lib/pace-bms
sudo chown pace-bms:pace-bms /opt/pace-bms /var/lib/pace-bms
```

Kopieer de bestanden uit deze repository naar `/opt/pace-bms` en maak de Python-omgeving:

```bash
cd /opt/pace-bms
sudo -u pace-bms python3 -m venv .venv
sudo -u pace-bms .venv/bin/pip install -r requirements.txt
sudo chmod +x pace_mqtt.py
```

Maak daarna de lokale configuratie:

```bash
sudo cp pace-bms.env.example /etc/pace-bms.env
sudo chmod 600 /etc/pace-bms.env
sudo nano /etc/pace-bms.env
```

Vervang de drie `PACE_SERIAL_BMS...`-waarden door de gevonden `/dev/serial/by-path/`-paden en vul de eigen MQTT-gegevens in.

Installeer en start de service:

```bash
sudo cp pace-bmsrs232.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now pace-bmsrs232
sudo systemctl status pace-bmsrs232 --no-pager
```

Bekijk bij problemen de laatste logregels:

```bash
sudo journalctl -u pace-bmsrs232 -n 100 --no-pager
```

Na een aanpassing aan `/etc/pace-bms.env`:

```bash
sudo systemctl restart pace-bmsrs232
```

De webportal is standaard bereikbaar op:

```text
http://IP-ADRES-VAN-DE-SERVER:8080/
```

De portal heeft zelf geen wachtwoord of gebruikerslogin, en kan wel instellingen naar de BMS'en schrijven. Iedereen die de pagina kan openen, kan dat dus ook. Gebruik hem alleen op je eigen, vertrouwde netwerk en stel hem niet rechtstreeks vanaf internet beschikbaar. Gebruik voor toegang buiten het lokale netwerk een VPN of een reverse proxy met authenticatie en HTTPS.

## MQTT instellen

MQTT-gegevens horen uitsluitend in `/etc/pace-bms.env`. Plaats het echte configuratiebestand niet in Git.

Voorbeeld:

```ini
PACE_MQTT_HOST=192.168.1.10
PACE_MQTT_PORT=1883
PACE_MQTT_USER=pace-monitor
PACE_MQTT_PASSWORD=gebruik-hier-een-eigen-sterk-wachtwoord
PACE_MQTT_BASE_TOPIC=bmsrs232
```

Betekenis:

| Variabele | Doel |
|---|---|
| `PACE_MQTT_HOST` | Hostnaam of IP-adres van de eigen broker |
| `PACE_MQTT_PORT` | Brokerpoort, meestal `1883` |
| `PACE_MQTT_USER` | MQTT-gebruiker; leeg laten wanneer de broker geen login gebruikt |
| `PACE_MQTT_PASSWORD` | Wachtwoord van die MQTT-gebruiker |
| `PACE_MQTT_BASE_TOPIC` | Basis van alle state- en availabilitytopics |

Overige instellingen in hetzelfde bestand:

| Variabele | Doel |
|---|---|
| `PACE_COULOMB_CAPACITY_AH` | Vaste capaciteit per pack voor de eigen telling, standaard `330`; vul je eigen waarde in |
| `PACE_CAN_BMS` | Pack dat via CAN met de omvormer is verbonden, standaard `BMS1` |

Wanneer `PACE_MQTT_USER` leeg is, probeert het programma zonder gebruikersnaam en wachtwoord te verbinden.

De belangrijkste topics volgen deze structuur:

```text
bmsrs232/availability
bmsrs232/bms1/availability
bmsrs232/bms1/<meting>
bmsrs232/bms2/<meting>
bmsrs232/bms3/<meting>
```

Home Assistant Discovery wordt retained gepubliceerd onder:

```text
homeassistant/<component>/<device>/<object>/config
```

Na de eerste succesvolle verbinding zouden de drie BMS-apparaten automatisch in Home Assistant moeten verschijnen. Oude discovery-entiteiten verdwijnen niet altijd vanzelf wanneer je later het basistopic wijzigt; verwijder in dat geval de oude retained discoveryberichten op de broker.

## Eén RS232-kabel

Deze release is ontworpen voor drie gelijktijdige, afzonderlijke kabels. Met slechts één aangesloten kabel blijft de service draaien en werkt de portal, maar alleen het pack waarvan pad én fysiek adres kloppen wordt bijgewerkt. De twee andere verbindingen blijven automatisch opnieuw proberen en melden een fout in de portal.

Eén kabel op de master gebruiken om drie parallelle packs uit te lezen is een andere bedrijfsmodus. Deze release gebruikt die modus niet. Parameterbediening via een gedeelde masterverbinding is bovendien niet zonder aanvullende adresverificatie veilig.

Voor een installatie met slechts één pack kan dezelfde code worden gebruikt, maar de huidige portal en MQTT Discovery blijven drie packs aanmaken. Een echte één-packmodus vraagt nog een kleine software-uitbreiding.

## Parameterbediening

Stop andere programma's die dezelfde seriële poort gebruiken. Twee lezers op één kabel kunnen geldige frames door elkaar halen.

De webportal kan ondersteunde instellingen schrijven. Iedere opdracht wordt naar het geselecteerde BMS gestuurd en daarna teruggelezen. Een time-out na het schrijven is geen bewijs dat de BMS de opdracht niet heeft uitgevoerd; controleer de waarde opnieuw voordat je nogmaals schrijft.

Maak vóór wijzigingen een export of noteer alle bestaande waarden. Fabrieksinstellingen zijn niet automatisch geschikt voor iedere accucel, packcapaciteit of omvormer.

## Historie en exports

De SOC-, stroom- en spanningsgrafieken tonen de laatste twee uur. De portal haalt daarvoor steeds alleen de nieuwe metingen op, en het lezen van grafieken houdt het meten niet op. SQLite bewaart compacte metingen elke vijf seconden gedurende 72 uur. Status- en parametergebeurtenissen blijven maximaal 30 dagen en 2.000 records bewaard; FCC- en cyclusgebeurtenissen maximaal één jaar en 3.000 records. De JSON-export gebruikt schema 3 en bevat de gegevens die nog bewaard zijn. Ruwe diagnostiek staat bij relevante gebeurtenissen; balansstatus blijft in de metingen beschikbaar.

De database staat standaard op:

```text
/var/lib/pace-bms/pace_history.sqlite3
```

Wijzig dit desgewenst met `PACE_HISTORY_DB`. De servicegebruiker moet schrijfrechten hebben op de bovenliggende map.

Daarnaast wordt bewaard:

| Gegevens | Bewaartermijn |
|---|---|
| Celmetingen bij SOC ≤ 20 % of cel ≤ 3,100 V, en bij SOC ≥ 90 % of cel ≥ 3,450 V | 45 dagen |
| Hoogste celdelta per dag | onbeperkt |
| SOC per uur (gemiddelde, laagste en hoogste) | onbeperkt |

JSON-exports kunnen ruwe BMS-status, celspanningen, tijden en parameterwijzigingen bevatten. Controleer deze bestanden voordat je ze openbaar deelt.

## Stoppen en verwijderen

Service stoppen of opnieuw starten:

```bash
sudo systemctl stop pace-bmsrs232
sudo systemctl restart pace-bmsrs232
```

Automatisch starten uitschakelen:

```bash
sudo systemctl disable --now pace-bmsrs232
```

## Beveiliging en privacy

- Commit `/etc/pace-bms.env`, echte MQTT-wachtwoorden en statuslogs niet.
- Gebruik voor dit programma bij voorkeur een afzonderlijke MQTT-gebruiker met alleen toegang tot het gekozen basistopic en Home Assistant Discovery.
- Publiceer geen eerder gebruikte brokerwachtwoorden. Wijzig een wachtwoord onmiddellijk wanneer het ooit in een script, chat, screenshot of Git-commit heeft gestaan.
- De `.gitignore` sluit lokale databases, exports, virtuele omgevingen en gangbare configuratiebestanden uit.

## Bekende beperkingen

- Alleen de genoemde PACE-protocolvariant en 16-celstatusindeling zijn onderzocht.
- Actief versus passief balanceren is niet uit de statusbits af te leiden.
- De numerieke CAN CCL wordt nog niet uitgelezen.
- FCC wordt gelezen en gelogd, maar niet geschreven; het precieze FCC-leeralgoritme is onbekend.
- De volstatus en 100% SOC veroorzaken niet noodzakelijk een FCC-herberekening.
- De webportal heeft geen ingebouwde authenticatie.

## Verantwoord gebruik

Een BMS is een beveiligingscomponent. Onjuiste spannings-, stroom- of temperatuurgrenzen kunnen cellen beschadigen of beveiligingen onbruikbaar maken. Vergelijk wijzigingen altijd met de specificaties van de gebruikte cellen en de packbouwer. Deze software vervangt geen elektrische beveiligingen, zekeringen of toezicht tijdens experimentele parameterwijzigingen.
