# big_data_architect

Plateforme de collecte et de préparation de données de marché crypto en temps réel, centrée sur le BTC, pour la recherche quantitative en microstructure de marché.

Le pipeline reçoit en continu les flux de Binance (spot et futures perpétuels), les stocke tels quels dans Kafka, les convertit vers un contrat de données neutre, puis écrit le tout en fichiers Parquet. Chaque nuit, les données brutes sont compactées, contrôlées, archivées dans un stockage objet S3 immuable, puis transformées en une couche Silver de données fiables (chaque événement une seule fois, typé et rangé par son heure métier) et en une couche Gold de barres prêtes pour la recherche. Les trades perdus par le flux sont récupérés après coup auprès de Binance, et l'historique public depuis 2021 peut être importé avec les mêmes règles. Seul le dossier `exchanges/binance/` connaît Binance : le reste du code ne dépend d'aucune plateforme.

## Architecture

```mermaid
flowchart TD
    WS["Binance WebSocket<br/>spot · futures /public · futures /market"] --> A[ws-spot] & B[ws-futures-public] & C[ws-futures-market]
    REST["Binance API REST"] --> D[rest-poller]
    A & B & C & D --> RAW[("Kafka · 9 topics bruts<br/>binance.marché.type.raw")]
    RAW --> N[normalizer]
    N --> V1[("Kafka · 9 topics v1<br/>marché.type.v1")]
    RAW --> S[sink]
    V1 --> S
    S --> P[("data/<br/>Parquet par topic et par jour")]
    P -->|chaque nuit| K[compaction<br/>+ porte qualité]
    K --> U[upload vérifié]
    U --> S3[("Stockage objet S3<br/>Bronze immuable")]
    P -->|après vérification S3| X[purge locale]
    K -->|Bronze compacté, lecture seule| SV[silver]
    SV --> SD[("silver/<br/>une table par type et par jour")]
    SD --> GO[gold]
    GO --> GD[("gold/<br/>barres_1m · barres_5m · jours")]
    SD -->|trous d'identifiants| CP[complément]
    REST2["API REST Binance<br/>puis archives publiques"] --> CP
    CP -->|fichier raw en plus| P
    ARC["Archives mensuelles<br/>data.binance.vision"] -.->|import historique| SD
    S3 -.->|replay| SV
```

Le projet suit une architecture **Lambda** et une organisation en médaillon :

| Couche | Contenu | Rôle |
| --- | --- | --- |
| Chaude (vitesse) | Kafka + Parquet v1 des 7 derniers jours sur le serveur | features en direct, débogage |
| Bronze (froide) | Les messages bruts de l'exchange, compactés, un fichier par topic et par jour, dans S3 | historique complet, source de vérité |
| Silver | Une table par type de donnée : dédoublonnée, typée, validée, rangée par heure métier | base de toutes les analyses |
| Gold | Une grille de barres par minute, 5 minutes et jour, avec la couverture de chaque barre | base des modèles et des tests d'hypothèses |

Seul le Bronze est archivé, avec les archives mensuelles importées. Le v1, Silver et Gold ne sont pas sauvegardés : ils se reconstruisent à l'identique depuis ces sources.

## Processus

Six processus Python tournent en continu, chacun dans son conteneur, et ne communiquent qu'à travers Kafka :

| Processus | Rôle | Commande |
| --- | --- | --- |
| `ws-spot` | Flux WebSocket spot | `python -m ingestion.run_ws spot` |
| `ws-futures-public` | Carnet d'ordres futures | `python -m ingestion.run_ws futures-public` |
| `ws-futures-market` | Trades, mark price et liquidations futures | `python -m ingestion.run_ws futures-market` |
| `rest-poller` | Open interest et snapshots du carnet, par API REST | `python -m ingestion.run_rest` |
| `normalizer` | Topics bruts → contrat neutre v1 | `python -m processing.run_normalize` |
| `sink` | Tous les topics → fichiers Parquet | `python -m storage.sink` |

Quatre tâches planifiées tournent chaque nuit sur le serveur, dans cet ordre :

| Tâche | Rôle |
| --- | --- |
| Compaction | Regroupe les fichiers bruts de chaque jour fermé en un fichier par topic. Rattrape les nuits manquées et ajoute les données arrivées après coup dans un fichier complémentaire, sans jamais réécrire un fichier archivé. Supprime les fichiers d'origine seulement si la porte qualité confirme que le contenu est identique |
| Upload | Copie vers S3 les jours compactés, compléments compris, puis compare les empreintes des deux côtés |
| Purge locale | Supprime du serveur les jours de plus de 7 jours, seulement s'ils sont entièrement compactés, présents et identiques dans S3 |
| Couches | Construit Silver puis Gold pour les jours prêts ; complète les trous de trades ; reconstruit les jours complétés. Seule l'étape de complément a accès au réseau |

Chaque tâche signale son résultat à un service de surveillance externe, qui alerte en cas d'échec ou d'absence d'exécution.

## Données collectées

| Flux Binance | Processus | Topic brut | Topic v1 | Table Silver |
| --- | --- | --- | --- | --- |
| `kline_1m` (spot) | `ws-spot` | `binance.spot.kline.raw` | `spot.kline.v1` | `spot.kline` |
| `aggTrade` (spot) | `ws-spot` | `binance.spot.trade.raw` | `spot.trade.v1` | `spot.trade` |
| `aggTrade` (futures) | `ws-futures-market` | `binance.futures.trade.raw` | `futures.trade.v1` | `futures.trade` |
| `markPrice@1s` | `ws-futures-market` | `binance.futures.markprice.raw` | `futures.markprice.v1` | `futures.markprice` |
| `forceOrder` | `ws-futures-market` | `binance.futures.liquidation.raw` | `futures.liquidation.v1` | `futures.liquidation` |
| `bookTicker` | `ws-futures-public` | `binance.futures.booktop.raw` | `futures.booktop.v1` | à venir |
| `depth@100ms` | `ws-futures-public` | `binance.futures.depth.raw` | `futures.depth.v1` | à venir |
| REST `openInterest`, toutes les 10 s | `rest-poller` | `binance.futures.open-interest.raw` | `futures.open-interest.v1` | `futures.open-interest` |
| REST `depth`, toutes les 5 min | `rest-poller` | `binance.futures.depth-snapshot.raw` | `futures.depth-snapshot.v1` | à venir |

Symbole suivi : `BTCUSDT`. Volume : environ 1,2 Go par jour de Bronze compacté. Collecte continue depuis novembre 2026.

**Historique** : avant la collecte, seuls les trades futures sont disponibles, à partir des archives mensuelles publiques de Binance (`aggTrades`, depuis 2021). Ces jours n'ont ni spot, ni mark price, ni open interest, et presque pas de liquidations.

## Couche Silver

Silver relit le Bronze archivé, jamais le cache v1 local, et le repasse dans la même normalisation que le flux en direct : une seule définition de chaque donnée, en direct comme en différé.

**Règles**
- **Heure métier** : une ligne appartient au jour de son événement (heure du trade, ouverture de la bougie), pas au jour de sa réception. Silver(J) lit donc le Bronze de J et du lendemain, pour un événement de 23:59:59 reçu après minuit.
- **Une seule fois** : les doublons dus à la livraison « au moins une fois » sont retirés de façon déterministe : version définitive d'abord (bougie clôturée), puis la plus récente, puis la première reçue. Deux exécutions produisent le même fichier.
- **Typé sans arrondi** : prix et quantités en décimal exact (`DECIMAL(38,18)`).
- **Heure de réception conservée** : chaque ligne garde `received_at`, pour mesurer la latence et pour qu'un backtest n'utilise une donnée qu'à partir du moment où elle était réellement connue.
- **Rien ne disparaît en silence** : chaque partition a un bilan qui doit s'équilibrer (lus = illisibles + hors du jour + invalides + versions provisoires + doublons + écrits), sinon rien n'est publié. Les lignes invalides sont mises de côté avec leur texte d'origine.
- **Traçable et idempotent** : un manifeste par partition liste ses fichiers d'entrée, la version des règles, le commit du code et une empreinte du contenu. Si un fichier complémentaire arrive ou si une règle change, la partition est reconstruite à la nuit suivante ; sinon, rien n'est refait.
- **Pas prêt n'est pas une erreur** : tant que le Bronze du jour et du lendemain n'est pas compacté, la tâche répond « pas prêt » (code 75) et réessaie la nuit suivante.

Le moteur ne connaît aucun type de donnée : chaque table est une définition déclarative (colonnes, types, clé d'identité, règle de validité) dans `layers/silver/tables.py`. Ajouter une table ne touche pas au moteur. Une table peut garder des champs absents du contrat v1 : la table `trade` conserve la plage des trades élémentaires de chaque agrégat (`premier_trade`, `dernier_trade`), sans changer les topics v1.

## Couche Gold

Gold lit Silver et produit trois tables, une partition par jour :

| Table | Grain | Contenu |
| --- | --- | --- |
| `barres_1m` | symbole × minute UTC | prix, volumes, flux acheteur/vendeur, mark price, open interest, liquidations, sessions de marché, couverture de la minute |
| `barres_5m` | symbole × 5 minutes | agrégat de `barres_1m`, rendements et couverture du bloc |
| `jours` | symbole × jour | variance réalisée et ses variantes, base, funding, open interest, liquidations, couverture du jour |

**Règles**
- **Grille complète** : 1 440 minutes par jour, même vides. Un trou reste visible au lieu de disparaître.
- **Couverture exacte** : les identifiants de trades se suivent sans trou ; une minute est complète si aucun trou ne la chevauche. Complète et sans trade = 0 (marché calme) ; incomplète = `NULL` (on ne sait pas). Jamais un zéro pour une donnée inconnue.
- **Connu à quel moment** : `disponible_a` donne l'heure de réception en direct ; une barre n'est utilisable dans un backtest qu'à partir de la fin de sa minute ou de cette heure, la plus tardive des deux. Les trades récupérés après coup sont comptés à part.
- **Calcul exact** : en décimal, converti une seule fois à la fin.
- **Filiation** : le manifeste garde l'empreinte de chaque partition lue. Si l'une change (trade complété, bord du jour arrivé, règle modifiée), la partition est reconstruite.
- **Origine du jour** : `collecte` (reçu en direct) ou `historique` (importé d'une archive). Les deux ne se mélangent jamais dans un même jour.
- **Sessions** : un calendrier des sessions (Asie, Europe, États-Unis, bourse américaine), défini en heure locale avec des règles de fuseau figées, pour que l'heure d'été soit juste et identique partout.

Les tables dérivées (`barres_5m`, `jours`) sont des définitions déclaratives, comme les tables Silver : un moteur commun vérifie les entrées, décide s'il faut reconstruire, calcule et publie.

**Contrôles d'hypothèses** (`layers/gold/controles.py`) : chaque choix de conception discutable (fiabilité des liquidations, choix de la barre de 5 minutes…) est écrit comme une hypothèse, avec sa mesure et son seuil de décision, versionnés avant de regarder les résultats. Verdict : confirmée, infirmée ou pas assez de données. Les seuils ne sont jamais ajustés après coup.

## Trous de trades et historique

**Complément des trous.** Chaque nuit, les trous d'identifiants de trades de Silver sont redemandés à Binance : d'abord par l'API REST, puis par les archives journalières publiques quand l'API ne remonte plus assez loin. Le complément est vérifié (chaque identifiant manquant une fois, voisins identiques à ceux reçus en direct) puis écrit dans le Bronze comme un fichier de plus, jamais dans Silver et jamais en réécrivant un fichier archivé. Silver et Gold se reconstruisent ensuite par filiation. Un trou qu'aucune source ne couvre encore n'est pas une erreur : il est retenté la nuit suivante.

**Import de l'historique.** Une archive mensuelle de trades futures est téléchargée, vérifiée par son empreinte, déposée telle quelle dans S3 (immuable), puis convertie en une partition Silver par jour, avec les mêmes règles et la même publication que le flux. Le manifeste indique l'origine et l'empreinte de l'archive. Une partition construite depuis le flux n'est jamais remplacée par l'archive. L'import avance un mois à la fois et s'arrête avant les tâches de nuit.

**Concordance.** Avant de mélanger historique et collecte dans un même modèle, chaque trade de Silver est comparé à l'archive publique du même jour. Sur les premiers 118 millions de trades comparés, 3 différaient : l'archive avait agrégé un trade élémentaire de plus que le flux. L'hypothèse a donc été corrigée et déclarée avant d'être testée de nouveau : le flux est un sous-ensemble de l'archive.

## Structure du dépôt

```
big_data_architect/
├── common/                   code partagé : contrats, Kafka, backoff, arrêt propre, logs
├── exchanges/binance/        tout le savoir propre à Binance
├── ingestion/                WebSocket et REST → topics bruts ; complément des trous, import de l'historique
├── processing/               normalisation → topics v1, rejeu du Bronze
├── storage/                  topics → fichiers Parquet, écriture atomique, quarantaine, compaction
├── quality/                  porte qualité, contrôles de continuité et de couverture
├── layers/                   couches de données : silver/, gold/
├── deploy/                   scripts et unités systemd des tâches de nuit, rattrapage, import, surveillance
├── docs/                     journal des arbitrages, procédures d'exploitation
├── tests/                    tests unitaires (pytest)
├── docker/                   docker-compose.yml (Kafka) et docker-compose.pipeline.yml (pipeline)
├── data/                     fichiers Parquet, non versionnés
├── 01 - doc/                 documents de cadrage
├── notebook/, sandbox/       essais
├── api/, chaos/, ml/, observability/, security/, streaming/
│                             réservés aux étapes suivantes
├── Dockerfile                image commune aux processus et aux tâches de nuit
├── requirements.txt          dépendances pour le développement local
└── requirements-pipeline.txt dépendances de l'image Docker
```

| Dossier | Fichiers principaux |
| --- | --- |
| `common/` | `events.py`, `contracts.py`, `errors.py`, `topics.txt`, `kafka_config.py`, `kafka_publisher.py`, `kafka_reader.py`, `backoff.py`, `shutdown.py`, `logging_setup.py` |
| `exchanges/binance/` | `adapter.py`, `streams.py`, `rest_client.py`, `normalize.py`, `controles.py`, `aggtrades.py`, `archives.py` |
| `ingestion/` | `config.py`, `adapter.py`, `stream_callbacks.py`, `routing.py`, `rest_poller.py`, `run_ws.py`, `run_rest.py`, `complement.py`, `run_complement.py`, `run_historique.py`, `concordance.py` |
| `processing/` | `normalizer.py`, `run_normalize.py`, `replay.py` |
| `storage/` | `parquet_writer.py`, `atomique.py`, `validation.py`, `quarantaine.py`, `sink.py`, `compaction.py`, `run_compaction.py` |
| `quality/` | `porte.py`, `continuite.py`, `couverture.py`, `inventaire.py`, `comparaison.py` |
| `layers/` | `publication.py` (publication atomique et manifestes, communs aux couches), `run_couches.py` (Silver puis Gold) |
| `layers/silver/` | `tables.py`, `moteur.py`, `pret.py`, `archive.py`, `run_silver.py` |
| `layers/gold/` | `barres.py`, `derivees.py`, `moteur.py`, `calendrier.py`, `controles.py`, `run_gold.py` |
| `deploy/` | `compaction/`, `upload/`, `purge/`, `silver/`, `rattrapage/`, `historique/`, `monitoring/`, `journald/` |
| `docs/` | `journal-arbitrages.md`, `runbooks/` |

## Prérequis

- Docker et Docker Compose v2
- Python 3.12 pour le développement local
- Sous Windows : WSL

## Démarrage en local

Depuis `docker/`, une seule fois, pour ne pas avoir à préciser les deux fichiers compose :

```bash
echo "COMPOSE_FILE=docker-compose.yml:docker-compose.pipeline.yml" > .env
```

Puis :

```bash
docker compose up -d --build   # Kafka, kafka-ui, création des topics, puis les 6 processus
docker compose ps              # kafka-init « Exited (0) », les autres « Up »
docker compose down            # arrêt ; les topics et data/ sont conservés
docker compose down -v         # arrêt et suppression des topics ; data/ est conservé
```

Pour démarrer Kafka seul, sans le pipeline : `docker compose -f docker-compose.yml up -d`.

| Service | Adresse |
| --- | --- |
| kafka-ui | http://localhost:8080 |
| Kafka depuis ta machine | `localhost:9092` |
| Kafka depuis un conteneur | `kafka:29092` |

Les processus du pipeline ne publient aucun port. Les tâches de nuit ne tournent que sur le serveur de production, mais les couches peuvent se lancer à la main sur des données locales :

```bash
# Silver puis Gold pour un jour et les 4 précédents
python3 -m layers.run_couches --data-dir data --silver-dir data/silver --gold-dir data/gold --jour 2026-12-06

# Contrôles d'hypothèses sur tout le Gold publié (rapport, sans effet sur les données)
python3 -m layers.gold.controles --gold-dir data/gold
```

## Vérifier que tout fonctionne

```bash
docker logs ws-futures-market --tail 5    # « Connexion établie (binance) »
docker logs sink --tail 5                 # « N lignes écrites dans M fichiers », environ une fois par minute

docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic futures.trade.v1 --max-messages 2

du -sh data                               # depuis la racine du dépôt
```

Rangement des fichiers Parquet, par topic et par jour :
- jour en cours : `data/<topic>/date=AAAA-MM-JJ/part-<id>.parquet`, un fichier par minute ;
- jour compacté (topics bruts) : `data/<topic>/date=AAAA-MM-JJ/compacte-AAAA-MM-JJ.parquet`, plus d'éventuels compléments `compacte-AAAA-MM-JJ.N.parquet` ;
- Silver : `<marché>.<type>/date=AAAA-MM-JJ/silver-AAAA-MM-JJ.parquet`, avec son `_manifeste.json` et, s'il y en a, ses rejets ;
- Gold : `<table>/date=AAAA-MM-JJ/`, avec son `_manifeste.json`.

Le même rangement est utilisé dans S3, ce qui permet de lire l'archive directement avec DuckDB.

## Développement local

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 -m pytest -q
```

Avec Kafka démarré, un processus peut aussi se lancer à la main depuis la racine, par exemple `python3 -m ingestion.run_ws spot`. Ne lance pas à la main un processus qui tourne déjà dans Docker : chaque message serait reçu deux fois.

Les tests ne demandent ni Kafka, ni accès à Binance, ni stockage S3 : chaque dépendance externe est remplacée par un faux objet qui respecte le même contrat. Ils couvrent le découpage des messages Binance, les normalisations, l'aiguillage vers les topics, le classement des erreurs REST, la planification des requêtes, la livraison « au moins une fois », l'écriture Parquet, le rejeu, la compaction et son rattrapage, la porte qualité, les contrôles de continuité, les tables Silver (doublons, minuit, divergences, rejets, idempotence), les barres Gold (couverture, bords du jour, filiation, origine), le complément des trous, l'import des archives, la concordance et le calendrier des sessions (heure d'été). Environ 290 tests, quelques dizaines de secondes.

## Chaîne de livraison

```mermaid
flowchart LR
    B[branche] --> PR[pull request]
    PR --> CI{"CI<br/>tests pytest<br/>+ recherche de secrets"}
    CI -->|vert| M[squash merge sur main]
    CI -->|rouge| B
    M --> T[tag vX.Y.Z]
    T --> R[build de l'image Docker]
    R --> G[(registre d'images)]
    G -->|image épinglée par empreinte| PROD[serveur]
```

- `main` est protégée : on n'y pousse jamais directement, tout passe par une pull request avec une CI verte.
- Une release se déclenche en poussant un tag `vX.Y.Z`. L'image est construite par la CI, jamais à la main.
- Le serveur utilise l'image par son empreinte (`@sha256:…`), pas par son tag : une image modifiée après coup ne serait pas exécutée.
- Le déploiement vérifie le tag, l'image et la liste des topics avant de toucher au serveur, puis contrôle que tous les services tournent et que le sink écrit.
- Les choix d'architecture sont tracés dans `docs/journal-arbitrages.md` : contexte, options, décision, conséquences.

## Qualité des données

La compaction passe par une **porte qualité** avant de supprimer quoi que ce soit :
- **Bloquant** : le fichier compacté doit contenir exactement les mêmes lignes que les fichiers d'origine (mêmes colonnes, même nombre de lignes, même empreinte). Sinon, rien n'est supprimé et la tâche échoue.
- **Non bloquant** : doublons, trades manquants (trous dans les identifiants), ruptures de séquence du carnet d'ordres et couverture incomplète de la journée (plus long silence, premier et dernier message) sont signalés, mais la donnée est quand même archivée. Une donnée avec un trou reste plus utile qu'aucune donnée.

Les contrôles propres à Binance sont déclarés dans `exchanges/binance/controles.py` et injectés dans la porte, sur le même modèle que les normalisations.

À l'écriture, chaque message est validé : un message illisible ou incohérent part en quarantaine (fichier JSONL par topic et par jour) au lieu d'être perdu ou de bloquer le flux. La surveillance alerte si la quarantaine reçoit des messages.

## Configuration

| Paramètre | Où | Valeur par défaut |
| --- | --- | --- |
| Adresse de Kafka | variable `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092`, et `kafka:29092` dans Docker |
| Dossier des fichiers Parquet | variable `DATA_DIR` | `data`, et `/data` dans Docker |
| Liste des topics | `common/topics.txt` | 18 topics |
| Flux et requêtes REST | `exchanges/binance/streams.py` | voir « Données collectées » |
| Fréquence d'écriture Parquet | `storage/parquet_writer.py` | toutes les 60 s ou toutes les 50 000 lignes |
| Jours gardés sur le serveur | variable `JOURS_LOCAL` de la purge | 7 |
| Tables Silver | `layers/silver/tables.py` | 6 tables, déduites des topics bruts |
| Jours de rattrapage Silver et Gold | option `--jours` de `run_couches` | 4 |
| Trades demandés par jour au complément, lors d'un rattrapage | variable `MAX_TRADES` du script de rattrapage | 50 000 |

`common/topics.txt` est la seule liste des topics : `kafka-init` la lit pour les créer, le code Python la lit pour refuser tout topic absent, et Silver en déduit les tables à construire. L'auto-création de topics est désactivée sur le broker.

Les secrets (clés S3, adresses de surveillance) ne sont jamais dans le dépôt ni dans l'image Docker : ils sont fournis au serveur par des fichiers de configuration locaux, lisibles par root uniquement.

## Conventions

**Topics**
- Brut : `<exchange>.<marché>.<type>.raw`, qui contient le message de l'exchange intact, dans une enveloppe `exchange`, `market`, `kind`, `symbol`, `received_at`, `payload`.
- Neutre : `<marché>.<type>.v1`, qui suit le contrat défini dans `common/contracts.py`. Un changement de format crée une `v2`, sans modifier la `v1`.
- Clé Kafka : le symbole, pour garder l'ordre des messages par symbole.

**Contrat v1**
- Prix et quantités en texte décimal : aucun arrondi avant le calcul.
- Horodatages en millisecondes UTC.
- Un champ que l'exchange ne fournit pas vaut `null`.

**Rangement par jour**
- Bronze : rangé par heure de réception (`received_at`).
- v1 : rangé par heure de l'événement côté exchange.
- Silver : rangé par heure métier (heure du trade, ouverture de la bougie).

**Livraison**
- Le normaliseur et le sink valident leur lecture seulement après avoir publié ou écrit le résultat : un crash ne perd aucun message.
- Si Kafka refuse durablement un message, le processus s'arrête en erreur et redémarre, plutôt que de continuer en perdant des données.
- Les fichiers sont écrits de façon atomique (fichier temporaire, synchronisation sur disque, renommage) : un fichier visible est toujours complet.
- En contrepartie, quelques doublons sont possibles dans le Bronze et le v1. Silver les retire grâce aux identifiants de Binance.

## Sécurité (principes)

La plateforme est conçue pour être attaquée lors d'une phase de pentest. Les principes appliqués :
- **Moindre privilège** : les conteneurs tournent sans root ; les tâches de nuit tournent sous des comptes dédiés ou dans des conteneurs sans réseau, sans capacités et en lecture seule sauf le strict nécessaire. Seuls le complément et le téléchargement de l'historique ont du réseau : le complément ne peut écrire que dans les dossiers bruts des trades et dans un dossier de transit vidé à la fin.
- **Ressources bornées** : mémoire, processeurs et nombre de processus limités par conteneur ; DuckDB a une limite de mémoire et déborde sur disque au lieu de faire tomber le serveur.
- **Source de vérité protégée** : Silver lit le Bronze monté en lecture seule ; un bug de transformation ne peut ni modifier ni supprimer les données brutes.
- **Archive immuable** : les objets S3 sont verrouillés en écriture unique (WORM) dès leur dépôt, archives historiques comprises. La clé utilisée par le serveur peut déposer et lire, mais pas supprimer.
- **Sources vérifiées** : une archive téléchargée n'est utilisée qu'après contrôle de son empreinte publiée ; un trade récupéré n'est écrit que si ses voisins correspondent à ceux reçus en direct.
- **Secrets hors du code** : aucun secret dans Git ni dans l'image ; recherche automatique de secrets dans la CI ; commits signés.
- **Vérifier avant de supprimer** : aucune donnée locale n'est supprimée sans preuve qu'une copie identique existe ailleurs.
- **Observable** : chaque tâche signale ses succès et ses échecs à une surveillance externe.

Pour signaler une vulnérabilité, ne pas ouvrir d'issue publique : contacter le mainteneur directement.

## Ajouter un flux

1. Ajouter le flux à un groupe dans `exchanges/binance/streams.py`.
2. Lui associer un type neutre dans `KINDS`, dans `exchanges/binance/adapter.py`.
3. Écrire sa normalisation et l'ajouter à `NORMALIZERS`, dans `exchanges/binance/normalize.py`, avec son type dans `common/contracts.py`.
4. Déclarer ses topics brut et v1 dans `common/topics.txt`.
5. Déclarer sa table dans `layers/silver/tables.py` : colonnes, types, heure métier, clé d'identité, règle de validité.
6. `python3 -m pytest -q` : un test échoue si l'un de ces éléments manque.

## Ajouter un exchange

1. Créer `exchanges/<nom>/` avec `adapter.py`, `streams.py`, `rest_client.py`, `normalize.py` et `controles.py`, sur le modèle de Binance.
2. Déclarer ses topics bruts dans `common/topics.txt`.
3. Remplacer les imports `exchanges.binance` dans `ingestion/run_ws.py`, `ingestion/run_rest.py`, `processing/run_normalize.py`, `storage/run_compaction.py` et `layers/silver/run_silver.py`.

`common/`, `storage/`, `quality/`, le moteur Silver, les topics v1 et tout ce qui les lit restent inchangés.

## État actuel

Le pipeline tourne en continu sur un serveur dédié depuis novembre 2026 : 3 connexions WebSocket, l'interrogation REST, la normalisation et l'écriture Parquet, soit de l'ordre de 20 000 à 30 000 lignes par minute. Chaque nuit, le Bronze est compacté, contrôlé, archivé dans S3 puis vérifié ; Silver et Gold sont construits ; les trous de trades sont complétés ; le serveur ne garde que les 7 derniers jours de Bronze. Une restauration depuis S3 a été testée : le fichier rapatrié est identique à l'octet près.

Mesures à date :
- **Trous de trades** : après rattrapage, plus aucun trade manquant dans Gold sur la période collectée.
- **Concordance flux / archives** : 41 jours, environ 118 millions de trades communs, 3 écarts expliqués (voir « Trous de trades et historique »), aucun trade présent seulement dans le flux.

Limites connues :
- **Coupures Binance** : Binance ferme chaque connexion WebSocket au bout de 24 h. La reconnexion est automatique et le court trou est complété ensuite, mais ces trades n'ont pas d'heure de réception en direct.
- **Liquidations** : Binance ne diffuse qu'une liquidation par seconde au maximum ; le flux est un indicateur, pas un relevé complet. Gold mesure cette saturation.
- **Historique** : trades futures seulement, sans heure de réception ; les autres données (spot, mark price, funding, open interest) n'existent qu'à partir de la collecte.
- **Kafka** : un seul broker, sans réplication. Une panne du serveur interrompt la collecte.
- **v1** : non compacté et non archivé ; au-delà de 7 jours, il se reconstruit depuis le Bronze.
- **Silver et Gold** : pas encore archivés dans S3 ni purgés du serveur ; le carnet d'ordres (bookTicker, depth) n'a pas encore de table Silver.

La suite est planifiée : import de l'historique depuis 2021, historique du funding et de l'open interest, protocole de recherche (hypothèses déclarées avant les tests, données de confirmation et d'évaluation mises de côté, seuils fixés à l'avance) puis baseline HAR de prévision de la volatilité, preuve de reconstruction complète depuis S3, chaos engineering (pannes simulées) et pentest de l'infrastructure.
