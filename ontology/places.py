"""Gazetteer for news text: straits, seas, coasts and ports, each as a point with an honest radius.

Points and radii are hand-set from a chart and mean "somewhere in here", never a fix. Ports also come from
data/ports.json (World Port Index names), minus those that are ordinary words or shared by distant towns.
"""

import re
import unicodedata
from functools import lru_cache
from typing import NamedTuple

from ontology.geo import nm, ports


class Place(NamedTuple):
    name: str
    lat: float
    lon: float
    radius: int          # NM
    precision: str       # port | passage | sea | coast
    strict: bool = False     # needs "Port of X", "off X" or "X, Country" around it


RANK = {"port": 3, "passage": 2, "coast": 1, "sea": 0}

# name|other spellings, lat, lon, radius NM
_PASSAGE = """Strait of Hormuz|Hormuz Strait|Straits of Hormuz|Hormuz,26.5,56.5,40
Suez Canal,30.4,32.35,50
Bab el-Mandeb|Bab al-Mandab|Bab el Mandeb Strait|Bab al Mandeb|Bab al-Mandeb,12.6,43.3,35
Strait of Malacca|Malacca Strait|Straits of Malacca|Malacca Straits,3.0,100.9,150
Singapore Strait|Strait of Singapore|Singapore Straits,1.2,103.9,35
Taiwan Strait,24.4,119.4,100
Strait of Gibraltar|Gibraltar Strait,35.95,-5.6,25
Dover Strait|Strait of Dover,51.0,1.5,25
English Channel,50.2,-1.0,120
Bosphorus|Bosporus|Bosphorus Strait|Bosporus Strait,41.1,29.07,12
Dardanelles,40.2,26.4,25
Sea of Marmara|Marmara Sea,40.7,28.2,50
Kerch Strait|Strait of Kerch,45.3,36.6,20
Panama Canal,9.1,-79.7,30
Cape of Good Hope,-34.6,18.5,80
Danish Straits|The Sound|Oresund|Great Belt|Fehmarnbelt|Fehmarn Belt,55.4,11.6,60
Kiel Canal,54.2,9.4,35
Skagerrak,57.9,9.0,60
Kattegat,56.9,11.4,50
Lombok Strait,-8.6,115.8,30
Sunda Strait,-6.0,105.6,30
Mona Passage,18.4,-67.8,40
Windward Passage,20.0,-74.0,40
Strait of Messina|Messina Strait,38.2,15.6,15
Strait of Sicily,37.0,11.5,80
Strait of Otranto,40.1,18.9,35
Mozambique Channel,-18.0,41.0,400
Korea Strait|Tsushima Strait,34.6,129.3,60
Tsugaru Strait,41.4,140.5,35
La Perouse Strait|Soya Strait,45.75,142.0,30
Bering Strait,65.8,-168.9,50
Luzon Strait|Bashi Channel,20.8,121.0,110
Balabac Strait,7.6,117.0,40
Pentland Firth,58.7,-3.1,15
Firth of Forth,56.05,-3.0,20
Firth of Clyde,55.4,-4.9,30
Scapa Flow,58.9,-3.05,10
The Solent|Solent,50.78,-1.3,12
Bristol Channel,51.35,-4.0,45
Humber Estuary|River Humber,53.6,-0.1,18
Thames Estuary,51.5,1.0,20
Elbe|Elbe River|River Elbe,53.85,9.1,35
Houston Ship Channel,29.7,-95.0,25
Chesapeake Bay,38.0,-76.2,90
Delaware Bay,39.1,-75.2,30
New York Harbor|New York Harbour|NY Harbor,40.65,-74.05,12
San Francisco Bay,37.75,-122.35,20
Laconian Gulf,36.5,22.8,25
Hurd Bank,35.9,14.8,15
Scarborough Shoal,15.15,117.75,20
Second Thomas Shoal,9.75,115.85,15
Sabina Shoal,9.75,116.45,15
Spratly Islands|Spratlys,9.5,113.5,170
Paracel Islands|Paracels,16.5,112.0,90
Senkaku Islands|Diaoyu Islands,25.75,123.5,30
Strait of Tartary|Tatar Strait,49.5,141.0,150
St. Lawrence River|St Lawrence River|Saint Lawrence River|St. Lawrence Seaway|St Lawrence Seaway,46.8,-71.2,250"""

_SEA = """Persian Gulf|Arabian Gulf,27.0,51.5,300
Gulf of Oman,24.6,58.6,140
Arabian Sea,17.0,64.0,600
Red Sea,19.5,38.8,650
Southern Red Sea,14.5,42.0,150
Gulf of Aden,12.4,47.5,260
Gulf of Suez,28.8,33.0,90
Gulf of Aqaba,28.8,34.7,60
Mediterranean|Mediterranean Sea,36.0,17.0,1100
Eastern Mediterranean|East Mediterranean,34.0,31.0,300
Western Mediterranean|Alboran Sea,38.0,3.5,350
Aegean Sea|Aegean,38.3,25.2,170
Adriatic Sea|Adriatic,43.0,15.0,260
Ionian Sea,38.0,19.0,160
Tyrrhenian Sea,40.0,12.0,180
Black Sea,43.3,34.3,330
Sea of Azov|Azov Sea,46.0,36.7,90
Caspian Sea,41.8,50.5,350
Baltic Sea|Baltic,57.0,19.5,380
Gulf of Finland,59.9,26.0,120
Gulf of Bothnia,62.5,19.8,200
Gulf of Riga,57.7,23.6,50
North Sea,56.0,3.5,300
German Bight,54.3,7.6,50
Irish Sea,53.7,-4.9,80
Celtic Sea,50.5,-8.0,120
Bay of Biscay,45.5,-4.5,200
Norwegian Sea,67.0,5.0,400
Barents Sea,73.0,36.0,400
Kara Sea,74.5,72.0,400
Northern Sea Route,74.0,110.0,1300
South China Sea|West Philippine Sea,13.0,114.0,650
East China Sea,29.0,125.0,330
Yellow Sea,36.0,123.5,220
Sea of Japan|East Sea,40.0,135.0,420
Sea of Okhotsk,54.0,150.0,450
Bay of Bengal,15.0,88.0,600
Andaman Sea,11.0,96.0,300
Gulf of Thailand,9.5,101.5,250
Java Sea,-5.0,110.5,350
Celebes Sea,3.5,122.0,280
Sulu Sea,8.5,120.0,200
Gulf of Guinea,2.0,4.0,500
Niger Delta,4.3,6.2,110
Gulf of Mexico|Gulf of America|US Gulf Coast|U.S. Gulf Coast,26.0,-91.0,500
Caribbean|Caribbean Sea,15.0,-74.0,800
Gulf of Alaska,57.5,-146.0,400
Bering Sea,58.0,-176.0,500
Great Lakes|Lake Superior|Lake Michigan|Lake Huron|Lake Erie|Lake Ontario,45.0,-84.0,330
Western Indian Ocean,-5.0,55.0,1000
Tasman Sea,-37.0,160.0,650
Coral Sea,-17.0,153.0,500"""

# Coasts short enough for a point to mean something: country|demonym, a point just offshore, radius. Longer coasts are left unplaced on purpose.
_COAST = """Oman|Omani,23.8,58.9,170
United Arab Emirates|UAE|Emirati,25.4,55.0,120
Qatar|Qatari,25.6,51.9,60
Bahrain|Bahraini,26.3,50.7,30
Kuwait|Kuwaiti,29.2,48.4,40
Iraq|Iraqi,29.7,48.8,30
Iran|Iranian,27.0,53.5,330
Yemen|Yemeni,13.8,43.5,250
Eritrea|Eritrean,15.7,39.8,180
Djibouti|Djiboutian,11.7,43.3,30
Somalia|Somali|Somaliland|Puntland,6.0,50.0,500
Sudan|Sudanese,19.8,37.6,150
Israel|Israeli,32.0,34.4,60
Gaza|Gaza Strip,31.5,34.2,20
Lebanon|Lebanese,33.9,35.3,50
Syria|Syrian,35.2,35.6,50
Cyprus|Cypriot,34.8,33.0,80
Crete|Cretan,35.2,24.8,90
Malta|Maltese,35.9,14.6,30
Libya|Libyan,32.4,17.5,350
Tunisia|Tunisian,36.0,11.3,150
Algeria|Algerian,37.0,3.0,280
Greece|Greek,37.5,23.8,220
Bulgaria|Bulgarian,42.9,28.2,60
Romania|Romanian,44.2,29.2,60
Georgia's Black Sea coast,42.0,41.4,50
Ukraine|Ukrainian,46.2,31.3,120
Crimea|Crimean,44.7,33.8,110
Albania|Albanian,41.0,19.3,70
Latvia|Latvian,57.2,21.4,80
Lithuania|Lithuanian,55.7,20.9,40
Estonia|Estonian,59.2,23.5,90
Finland|Finnish,60.0,24.0,200
Poland|Polish,54.6,17.5,110
Denmark|Danish,55.8,10.8,120
Belgium|Belgian,51.4,3.0,30
Netherlands|Dutch|The Netherlands,52.8,4.3,90
Iceland|Icelandic,64.5,-21.5,220
Ireland|Irish,52.8,-8.5,170
Portugal|Portuguese,39.5,-9.4,190
Canary Islands,28.3,-15.6,140
Azores,38.5,-28.0,190
Senegal|Senegalese,14.6,-17.6,130
Ghana|Ghanaian,5.2,-0.8,150
Togo|Togolese,6.0,1.3,30
Benin|Beninese,6.2,2.4,40
Nigeria|Nigerian,4.6,5.5,200
Cameroon|Cameroonian,3.7,9.3,90
Equatorial Guinea,3.0,9.0,110
Gabon|Gabonese,-0.7,8.8,190
Angola|Angolan,-9.5,12.8,380
Namibia|Namibian,-22.5,14.2,380
Kenya|Kenyan,-3.5,40.2,130
Tanzania|Tanzanian,-6.6,39.6,190
Madagascar|Malagasy,-18.0,49.6,420
Mauritius|Mauritian,-20.2,57.5,40
Reunion Island,-21.1,55.5,30
Seychelles,-4.6,55.5,80
Maldives|Maldivian,3.5,73.3,230
Sri Lanka|Sri Lankan,7.0,79.6,150
Lakshadweep,10.8,72.7,100
Kerala,9.8,76.0,160
Bangladesh|Bangladeshi,21.8,91.3,110
Singapore|Singaporean,1.22,103.9,25
Brunei|Bruneian,5.1,114.8,50
Cambodia|Cambodian,10.5,103.4,80
Taiwan|Taiwanese,23.8,120.0,150
South Korea|South Korean,34.4,127.6,190
North Korea|North Korean,39.2,127.8,200
Hong Kong,22.2,114.2,25
Okinawa,26.4,127.6,90
Cuba|Cuban,22.4,-80.0,350
Haiti|Haitian,18.9,-72.9,110
Dominican Republic|Dominican,18.6,-70.0,140
Jamaica|Jamaican,17.9,-77.2,80
Puerto Rico|Puerto Rican,18.3,-66.4,70
Trinidad|Trinidad and Tobago|Trinidadian,10.5,-61.6,60
Barbados|Barbadian,13.1,-59.7,30
Venezuela|Venezuelan,11.2,-67.0,300
Guyana|Guyanese,7.2,-58.0,130
Suriname|Surinamese,6.3,-55.3,100
Panama|Panamanian,9.0,-79.6,130
Costa Rica|Costa Rican,9.7,-84.8,150
Ecuador|Ecuadorian,-1.8,-80.9,150
Uruguay|Uruguayan,-34.9,-55.5,120
Falkland Islands,-51.7,-59.0,160
East Timor|Timor-Leste,-8.7,126.0,110
Galapagos Islands,-0.6,-90.6,120
Svalbard,78.0,14.0,200
Shetland Islands|Shetland,60.3,-1.2,50
Orkney Islands|Orkney,58.95,-3.0,30
Isle of Wight,50.65,-1.3,15
Wales|Welsh,52.4,-4.8,90
Anglesey,53.3,-4.5,20
Sicily|Sicilian,37.5,14.2,110
Sardinia|Sardinian,40.0,8.9,110
Corsica|Corsican,42.1,9.0,70
Gotland,57.5,18.6,45
Bornholm,55.1,14.9,25"""

# Ports and terminals in the news that the port list lacks or spells differently.
_PORT = """Ras Isa,15.12,42.6,12
Hodeidah|Hudaydah|Al Hudaydah|Hodeida,14.83,42.9,12
Salif,15.31,42.67,10
Mokha|Mocha,13.32,43.22,12
Mukalla,14.52,49.13,12
Fujairah|Fujairah anchorage,25.2,56.42,18
Khor Fakkan|Khorfakkan,25.35,56.4,10
Jebel Ali,25.0,55.02,12
Ruwais,24.15,52.73,15
Sharjah,25.37,55.35,12
Ras Al Khaimah,25.82,55.95,12
Das Island,25.15,52.87,12
Zirku Island,24.87,53.07,12
Ras Laffan,25.92,51.65,15
Mesaieed,24.98,51.6,12
Ras Tanura,26.65,50.17,15
Juaymah,26.93,50.03,12
Dammam,26.5,50.22,12
Yanbu,23.95,38.2,12
Rabigh,22.73,38.97,12
Jizan|Jazan,16.9,42.53,12
Neom|Duba,27.55,35.52,20
Basra|Basrah|Al Basrah Oil Terminal|Basrah Oil Terminal|Basra Oil Terminal,29.65,48.82,25
Khor Al Zubair|Khor al-Zubair,30.18,47.88,12
Umm Qasr,30.03,47.95,12
Al Faw|Al-Faw|Grand Faw,29.85,48.55,15
Mina Al Ahmadi|Mina al-Ahmadi,29.07,48.16,12
Shuaiba,29.03,48.17,12
Kharg Island|Kharg,29.23,50.32,15
Bandar Abbas|Shahid Rajaee,27.12,56.07,18
Qeshm|Qeshm Island,26.8,55.9,35
Larak|Larak Island,26.86,56.36,10
Assaluyeh|Asaluyeh,27.47,52.6,12
Bandar Imam Khomeini,30.42,49.08,15
Jask,25.64,57.77,15
Chabahar,25.3,60.62,12
Lavan Island,26.8,53.35,12
Sirri Island,25.9,54.53,12
Abu Musa,25.87,55.03,12
Duqm,19.67,57.72,15
Musandam|Khasab,26.3,56.3,25
Limah,25.95,56.45,12
Port Sudan,19.62,37.23,12
Ain Sukhna|Ain Sokhna,29.6,32.36,12
Port Said,31.28,32.32,12
Eilat,29.55,34.96,8
Ashdod,31.83,34.63,10
Ashkelon,31.67,34.53,10
Haifa,32.83,34.98,10
Tartus|Tartous,34.9,35.85,10
Banias|Baniyas,35.23,35.93,10
Latakia,35.52,35.76,10
Iskenderun,36.6,36.17,15
Ceyhan,36.85,35.92,12
Tuzla,40.83,29.28,10
Novorossiysk|Novorossiisk,44.68,37.82,12
Taman,45.13,36.68,12
Port Kavkaz|Kavkaz,45.34,36.67,8
Temryuk,45.33,37.37,10
Tuapse,44.09,39.07,10
Feodosia,45.03,35.4,10
Sevastopol,44.62,33.5,12
Mariupol,47.05,37.5,10
Odesa|Odessa,46.5,30.77,12
Chornomorsk,46.33,30.68,8
Pivdennyi|Pivdenny|Yuzhny,46.6,31.02,8
Izmail,45.33,28.85,10
Mykolaiv,46.95,31.97,12
Snake Island,45.25,30.2,10
Constanta|Constanța,44.15,28.67,12
Ust-Luga,59.68,28.42,12
Primorsk,60.34,28.7,12
Vysotsk,60.63,28.57,10
St. Petersburg|Saint Petersburg|St Petersburg,59.9,30.1,15
Baltiysk,54.65,19.88,10
Sabetta,71.27,72.07,15
Dudinka,69.4,86.18,12
Kozmino,42.73,133.05,12
Gothenburg,57.69,11.85,12
Copenhagen,55.7,12.62,10
Aarhus,56.15,10.25,10
Gdansk,54.4,18.7,10
Ijmuiden,52.46,4.55,8
Vlissingen|Flushing,51.45,3.6,10
Antwerp,51.27,4.35,12
Ghent,51.1,3.75,10
Felixstowe,51.95,1.32,8
Immingham,53.63,-0.19,8
Harwich,51.95,1.28,8
Holyhead,53.32,-4.62,8
Milford Haven,51.7,-5.05,10
Fishguard|Fishguard Bay,52.01,-4.98,8
Lerwick,60.15,-1.14,10
Tilbury,51.45,0.35,8
Lisbon,38.69,-9.2,12
Las Palmas,28.14,-15.41,10
Tangier Med|Tanger Med,35.89,-5.5,8
Algiers,36.77,3.07,10
Misrata,32.37,15.22,10
Benghazi,32.11,20.05,10
Zawiya|Zawiyah,32.8,12.7,10
Piraeus,37.94,23.6,10
Kalamata,37.0,22.1,10
Augusta,37.2,15.23,8,strict
Genoa,44.4,8.91,10
Venice,45.42,12.42,12
Naples,40.83,14.27,10
Lagos,6.4,3.38,15
Bonny|Bonny Island,4.4,7.15,12
Dakar,14.68,-17.42,10
Lome|Lomé,6.13,1.29,10
Conakry,9.52,-13.73,12
Mombasa,-4.07,39.67,10
Mogadishu,2.03,45.35,12
Hafun|Eyl|Bosaso,10.0,51.0,80
Port Louis,-20.15,57.5,10
Durban,-29.87,31.05,12
Gqeberha|Ngqura,-33.8,25.7,15
Saldanha Bay,-33.03,17.95,12
Mundra,22.74,69.7,12
Kandla,23.0,70.22,12
Nhava Sheva|Jawaharlal Nehru Port,18.95,72.95,10
Mumbai,18.93,72.8,12
Chennai,13.1,80.3,10
Kolkata,21.7,88.0,40
Cochin|Kochi,9.97,76.23,10
Vizhinjam,8.37,76.99,10
Visakhapatnam|Vizag,17.68,83.3,10
Karachi,24.8,66.97,12
Port Qasim,24.77,67.33,10
Colombo,6.95,79.84,10
Hambantota,6.12,81.1,12
Chittagong|Chattogram,22.3,91.78,15
Port Klang|Klang,3.0,101.35,12
Tanjung Pelepas,1.36,103.55,8
Johor|Tanjung Piai,1.35,104.1,30
Batam,1.13,104.05,12
Tanjung Priok|Jakarta,-6.08,106.88,12
Balikpapan,-1.28,116.8,12
Laem Chabang,13.08,100.88,10
Map Ta Phut,12.65,101.15,10
Vung Tau,10.3,107.05,12
Haiphong,20.8,106.75,12
Ho Chi Minh City,10.4,106.95,25
Manila Bay,14.5,120.75,20
Subic Bay|Subic,14.8,120.2,12
Kaohsiung,22.6,120.27,10
Keelung,25.15,121.75,10
Shenzhen|Yantian|Shekou,22.5,114.1,20
Shanghai|Yangshan,31.0,122.1,35
Ningbo|Ningbo-Zhoushan,29.95,121.9,25
Qingdao,36.05,120.3,12
Tianjin,38.95,117.85,15
Dalian,38.95,121.7,12
Busan|Pusan,35.08,129.08,12
Incheon,37.45,126.6,12
Ulsan,35.48,129.4,10
Yeosu|Gwangyang,34.85,127.75,15
Mokpo,34.78,126.35,15
Jeju|Jeju Island,33.4,126.55,40
Nagoya,35.03,136.85,12
Osaka,34.62,135.4,10
Port Hedland,-20.28,118.57,12
Gladstone,-23.83,151.3,12
Fremantle,-32.05,115.7,10
Port Everglades,26.09,-80.11,8
Port Canaveral,28.41,-80.6,8
Port of Virginia|Hampton Roads,36.95,-76.33,12
Port Arthur,29.83,-93.95,12
Corpus Christi,27.8,-97.25,12
Port Fourchon,29.1,-90.2,12
San Pedro Bay,33.72,-118.2,12
Los Angeles,33.72,-118.26,10
Long Beach,33.75,-118.2,10
Havana,23.16,-82.35,10
Moa,20.67,-74.93,10,strict
Jose Terminal|José Terminal,10.15,-64.85,15
Puerto La Cruz,10.23,-64.63,10
Amuay|Punto Fijo,11.75,-70.23,12
La Guaira,10.6,-66.93,10
Port-au-Prince,18.57,-72.37,12
Port of Spain,10.65,-61.53,10
Georgetown Guyana,6.83,-58.17,10
Callao,-12.05,-77.17,10
Santos,-23.99,-46.3,12,strict
Rio de Janeiro,-22.9,-43.15,12
Paranagua,-25.5,-48.4,12
Rosario,-32.95,-60.62,15,strict
Porticello,38.09,13.54,6
Nab Tower,50.67,-0.95,8
Beachy Head,50.7,0.25,12
Port Stanley,-51.69,-57.85,12"""

# Names on the port list that are ordinary words, surnames, ship-company names or better known as something else: only with firm context.
_STRICT = {x.strip() for x in """split, bar, nice, hope, male, mobile, natal, colon, turbo, progreso, rota, eden, gary, derby, hull, cork, douglas, stewart, wick, poole, sete, moss, alta,
stord, faro, porto, praia, horta, manta, safi, bata, lae, tema, tyne, erie, buffalo, bristol, cambridge, richmond, hamilton, windsor, santos, salvador, victoria, sydney, london, wilmington,
portland, newport, portsmouth, plymouth, alexandria, georgetown, george town, kingston, freeport, boston, norfolk, houston, trenton, quincy, rochester, cordova, bangor, bay city, olympia,
sacramento, monterey, bridgeport, new haven, albany, nelson, napier, westport, picton, darwin, perth, melbourne, wellington, auckland, chatham, digby, shelburne, springdale, midland, bathurst,
yarmouth, summerside, argentia, vancouver, toronto, detroit, chicago, cleveland, milwaukee, duluth, nome, sitka, juneau, philadelphia, charleston, savannah, tampa, miami, seattle, tacoma,
san diego, san francisco, new york, honolulu, galveston, jacksonville, monaco, cannes, brest, paros, samos, rhodes, corfu, barcelona, valencia, cartagena, la plata, la paz, loreto, calvi,
campana, corinto, coronel, castro, cristobal, balboa, matanzas, liverpool, glasgow, dublin, belfast, dover, falmouth, sunderland, inverness, aberdeen, dundee, leith, montrose, oban, greenock,
newcastle, devonport, hamburg, bremen, kiel, emden, oslo, bergen, stockholm, helsinki, turku, tallinn, riga, visby, malmo, amsterdam, rotterdam, bordeaux, marseille, cadiz, vigo, bilbao,
malaga, istanbul, izmir, tokyo, osaka, kobe, yokohama, nagasaki, taipei, manila, bangkok, dubai, abu dhabi, doha, muscat, beirut, tunis, corner brook, grand bank, bonanza, port elizabeth,
east london, sandspit, green bay, long beach, los angeles, tripoli, coos bay, buka, kieta, eureka, stockton, beaumont, newark, gloucester city, racine, saginaw, midland, gibraltar""".split(",")}
# Same name, far apart: which one shipping news means. None: do not guess.
_WHICH = {"sydney": (-33.85, 151.25), "vancouver": (49.29, -123.12), "alexandria": (31.18, 29.86), "baltimore": (39.2, -76.45), "cartagena": (10.4, -75.55), "liverpool": (53.45, -3.05),
          "newcastle": (-32.92, 151.79), "tripoli": (32.92, 13.2), "saint george": None, "san antonio": (-33.58, -71.62), "surabaya": (-7.2, 112.73), "georgetown": (6.82, -58.17)}
_ALSO = {"Klaipeda": "Memel", "Al Kuwayt": "Kuwait City", "Goteborg": "Göteborg", "Szczecin": "Stettin", "Le Havre": "Port of Le Havre", "Tel Aviv Yafo": "Tel Aviv", "Yangon": "Rangoon",
         "Bombay": "Bombay Port", "A Coruna": "Coruña", "Dunkerque": "Dunkirk", "Rijeka": "Fiume", "Canakkale": "Çanakkale", "Iraklion": "Heraklion", "Elat": "Elath"}
_SUFFIX = {"england", "scotland", "wales", "uk", "u.k", "ireland", "france", "spain", "italy", "croatia", "turkey", "turkiye", "norway", "sweden", "finland", "germany", "australia", "canada",
           "egypt", "colombia", "brazil", "chile", "argentina", "mexico", "alabama", "texas", "maine", "oregon", "california", "florida", "virginia", "maryland", "massachusetts", "washington",
           "new zealand", "south africa", "greece", "portugal", "denmark", "netherlands", "japan", "china", "india", "libya", "lebanon", "montenegro", "maldives", "guyana", "algeria", "n.j", "va", "ga", "s.c"}


def fold(s: str) -> str:
    """Lower case, no accents, dots or hyphens, so spellings compare equal."""
    s = unicodedata.normalize("NFKD", s.translate(_FLAT)).encode("ascii", "ignore").decode().lower()
    return " ".join(re.sub(r"[^a-z0-9]+", " ", s.replace("'", "").replace(".", "")).split())


_FLAT = str.maketrans({"ø": "o", "Ø": "O", "’": "'", "‑": "-", "ł": "l", "đ": "d", "ß": "ss", "æ": "ae", "å": "a", "ı": "i", "İ": "I"})


@lru_cache(1)
def gazetteer() -> dict[str, Place]:
    """Folded name -> Place. About 1,300 names, 0.4 MB."""
    g, seen = {}, {}
    for name, lat, lon in ports():
        for n in [name.split(",")[0]] + ([_ALSO[name]] if name in _ALSO else []):
            k = fold(re.sub(r"\(.*\)|/.*", "", n))
            if len(k) < 4: continue
            if k in _WHICH:
                if not _WHICH[k]: continue
                lat, lon = _WHICH[k]
            elif k in seen and nm(*seen[k], lat, lon) > 30: g.pop(k, None); continue      # two different towns: say nothing
            seen[k] = (lat, lon)
            g[k] = Place(n, lat, lon, 12, "port", k in _STRICT or len(k) < 5)
    for text, kind in ((_SEA, "sea"), (_COAST, "coast"), (_PASSAGE, "passage"), (_PORT, "port")):
        for line in text.splitlines():
            names, lat, lon, r, *strict = line.split(",")
            first = names.split("|")[0]
            for n in names.split("|"):
                if kind != "coast" or n not in _DEMONYMS: g[fold(n)] = Place(first, float(lat), float(lon), int(r), kind, bool(strict))
                else: g[fold(n)] = Place(first, float(lat), float(lon), int(r), "demonym")
    return g


_DEMONYMS = {n for line in _COAST.splitlines() for n in line.split(",")[0].split("|")[1:] if n.endswith(("i", "ese", "an", "ish", "ch", "ic", "ek", "ot", "sh", "gasy")) and n not in ("Trinidad and Tobago",)}
_WORD = re.compile(r"[^\W_]+(?:['’.\-‑][^\W_]+)*\.?")
_BEFORE = re.compile(r"(?:\b(?:off(?: of)?|near|in|at|outside|around|port of|ports of|harbou?r of|anchorage at|approach(?:es|ing) to|coast of|waters of|waters off|north of|south of|east of|west of|on|across|through|inside|toward|towards|struck|hits?|between|and|including|include)(?: the)?(?: \w+ern)?(?: (?:port|city|strait|island|coast)(?: of)?)? ?)$", re.I)
_FIRM = re.compile(r"\b(?:off|near|outside|port of|ports of|harbou?r of|anchorage at|approach(?:es|ing) to|waters off|in|at)(?: the)?(?: port (?:city )?of)? ?$", re.I)
_AWAY = re.compile(r"\b(?:bound for|headed (?:for|to)|heading (?:for|to)|en route to|en route from|destined for|departed(?: from)?|sail(?:ed|ing) (?:from|to)|from|to|supply(?:ing)?|against|by|ban on|blames?|says?|told|with|between) (?:the )?$", re.I)
_AFTER_NO = re.compile(r"^(?:[-‑–](?:based|bound|flagg?ed|led|backed|owned|registered|listed|linked|headquartered|built|operated|controlled|managed)|['’]s? (?:government|navy|ministry|president|minister|state|national)| (?:Express|Exchange|Klipper|Airlines|Shipping|Maritime|Energy|Lines?|Group|Navy|Marine|Petroleum|Offshore|Index|says|flagged|based|registered|owned|operated|time)\b)")
_WATERS = re.compile(r"^(?:['’]s)? (?:territorial |coastal |southern |northern |eastern |western |southeastern |southwestern )?(?:waters|coast|coastline|ports?|anchorages?|shores?|exclusive economic zone|EEZ|terminals?)\b", re.I)


def mentions(text: str) -> list[tuple[Place, int, bool]]:
    """[(place, character position, named as a location)] in order. Names of firms, flags and destinations are left out."""
    g, words, out, i = gazetteer(), [(m.group(), m.start(), m.end()) for m in _WORD.finditer(text)], [], 0
    while i < len(words):
        for n in range(min(5, len(words) - i), 0, -1):
            a, b = words[i][1], words[i + n - 1][2]
            raw = text[a:b]
            if not raw[0].isupper() or re.search(r"[,;:]|[a-z]\. ", raw): continue
            p = g.get(fold(raw)) or (g.get(fold(raw[:-2])) if raw.endswith(("'s", "’s")) else None)
            if not p: continue
            before, after = text[max(0, a - 40):a], text[b - (2 if raw.endswith(("'s", "’s")) else 0):b + 45]
            if p.precision == "demonym":
                if not _WATERS.match(after): break
                p = p._replace(precision="coast")
                out.append((p, a, True)); i += n - 1
                break
            i += n - 1
            if _AFTER_NO.match(after): break
            tail = fold(after.split(",")[1].split(".")[0])[:20] if after.startswith(",") and after.count(",") else ""
            country = any(tail == fold(s) or tail.startswith(fold(s) + " ") for s in _SUFFIX)
            firm = bool(_FIRM.search(before)) or country or re.match(r" (?:port|harbou?r|anchorage)\b", after, re.I)
            if p.strict and (not firm or raw.isupper() and not country): break
            away = _AWAY.search(before) and not re.search(r"\bport of $|approaches to $", before, re.I)
            out.append((p, a, bool(firm or _BEFORE.search(before) or _WATERS.match(after)) and not away))
            if away: out[-1] = (p._replace(strict=True), a, False)
            break
        i += 1
    return out


_GULF = re.compile(r"(?<!Persian )(?<!Arabian )(?<!US )(?<!U\.S\. )(?<!American )\bGulf\b(?! (?:of|Coast|Energy|Marine|Air|Oil|Craft|Island|Navigation|Agency|Cooperation))")


def locate(title: str, body: str = "") -> Place | None:
    """The place a report is about: the most specific one in the headline, sharpened by the text when the text agrees."""
    gulf = re.search(r"\b(?:Iran|Hormuz|Oman|Iraq|UAE|Emirat|Kuwait|Qatar|Saudi|Mideast|Middle East|Fujairah)", title + " " + body)
    fix = lambda s: _GULF.sub("Persian Gulf", s) if gulf else s
    top = [m for m in mentions(fix(title)) if not m[0].strict or m[2]]
    low = [m for m in mentions(fix(body)) if m[2]]
    best = max(top, key=lambda m: (m[2], RANK[m[0].precision], -m[1]), default=None)
    if best and RANK[best[0].precision] >= 2: return best[0]
    if best:
        near = [m for m in low if RANK[m[0].precision] > RANK[best[0].precision] and nm(m[0].lat, m[0].lon, best[0].lat, best[0].lon) <= best[0].radius + 60]
        return (max(near, key=lambda m: (RANK[m[0].precision], -m[1])) if near else best)[0]
    if not low: return None
    first = low[0][0]
    near = [m[0] for m in low if nm(m[0].lat, m[0].lon, first.lat, first.lon) <= first.radius + 60]
    return max(near, key=lambda p: RANK[p.precision])


# South, west, north, east; first match wins, so small areas come first.
REGIONS = {"Persian Gulf and Gulf of Oman": (22.0, 47.0, 31.0, 62.0), "Red Sea and Gulf of Aden": (10.0, 32.0, 30.6, 54.0), "Black Sea": (40.9, 27.5, 47.5, 42.0),
           "Mediterranean": (30.0, -5.7, 46.0, 36.5), "Baltic": (53.5, 9.5, 66.0, 30.5), "North-west Europe": (43.0, -25.0, 66.0, 9.5), "Arctic": (66.0, -180.0, 90.0, 180.0),
           "West Africa": (-35.0, -26.0, 30.0, 20.0), "Indian Ocean": (-45.0, 20.0, 30.0, 98.0), "South-east Asia": (-11.0, 92.0, 22.0, 127.0), "East Asia": (21.0, 105.0, 62.0, 165.0),
           "Oceania": (-60.0, 105.0, 21.0, 180.0), "Pacific Ocean": (-60.0, -180.0, 66.0, -135.0), "Americas": (-60.0, -135.0, 66.0, -26.0)}


def region(lat, lon) -> str:
    return next((k for k, (s, w, n, e) in REGIONS.items() if s <= lat <= n and w <= lon <= e), "Other waters")
