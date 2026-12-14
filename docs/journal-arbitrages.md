# Journal d'arbitrages

Chaque décision structurante du projet : le contexte, les options étudiées, le choix et ce qu'il coûte.
Une entrée par décision, la plus récente en haut. Une décision remise en cause n'est pas effacée :
une nouvelle entrée la remplace et cite l'ancienne.

| # | Date | Décision | Statut |
|---|---|---|---|
| 12 | 2026-12-14 | Copies immuables vers S3 comparées par empreinte, pas par date | En vigueur |
| 11 | 2026-12-08 | Quarantaine du sink en fichiers JSONL plutôt qu'en topic Kafka | En vigueur |
| 10 | 2026-11-22 | Les archives déposées par le serveur sont illisibles pour la clé admin | Accepté |
| 9 | 2026-11-22 | Garder 7 jours de données sur le serveur, raw et v1 | En vigueur |
| 8 | 2026-11-17 | Porte qualité par empreinte plutôt que par comparaison ligne à ligne | En vigueur |
| 7 | 2026-11-16 | Chiffrement des archives : TLS seul | En vigueur |
| 6 | 2026-11-16 | Rétention illimitée de l'historique jusqu'à la fin de la phase algo | En vigueur |
| 5 | 2026-11-16 | Archiver le Bronze seul dans S3, pas le v1 | En vigueur |
| 4 | 2026-11-16 | Stockage objet : Hetzner Object Storage | En vigueur |
| 3 | 2026-11-05 | DuckDB pour le traitement, Spark en comparatif sur le PC | En vigueur |
| 2 | 2026-10-19 | Horizon de trading intraday, pas haute fréquence | En vigueur |
| 1 | 2026-10-19 | Séparer le brut (raw) du contrat neutre (v1) | En vigueur |

---

## 12. Copies immuables comparées par empreinte — 2026-12-14

**Contexte.** L'upload de nuit a échoué (code 6) sur 6 compléments de trades : « Timestamp mismatch between immutable objects ». Le rattrapage les avait envoyés dans S3, puis recopiés dans le Bronze local avec `install` sans `-p` : même contenu, date plus récente d'une à deux secondes. Avec `--immutable`, rclone compare la taille et la date, et a pris ces fichiers pour des fichiers modifiés. Rien n'a été écrasé (Object Lock), mais l'alerte serait restée rouge jusqu'à la purge de ces jours, et aurait masqué une vraie panne. Le même défaut bloquait la relance d'un mois d'historique : le zip retéléchargé a une nouvelle date.
**Options.** Garder la date partout (`install -p`) et rester strict sur la date ; ou comparer par empreinte (`--checksum`) ; ou les deux.
**Décision.** Les deux. `install -p` corrige la cause ; `--checksum` sur toutes les copies `--immutable` (upload, rattrapage, historique) fait porter la règle sur ce qui compte : le contenu. Un contenu différent reste refusé. Deux tests gardent ces règles (texte des scripts) et un test relance un mois d'historique.
**Conséquences.** L'upload relit chaque nuit les fichiers candidats pour calculer leur empreinte (la vérification qui suit le faisait déjà) : quelques dizaines de secondes de lecture en plus. La date n'est plus une preuve d'intégrité ; l'empreinte l'est.

## 11. Quarantaine du sink en fichiers JSONL — 2026-12-08

**Contexte.** Un seul message malformé faisait planter le sink en boucle : l'archivage du Bronze s'arrêtait.
**Options.**
- Topic Kafka « lettre morte » (`*.dlq`) : standard, rejouable ; mais 9 topics de plus et des ACL à prévoir.
- Fichiers JSONL dans `data/_quarantaine/` : simples, lisibles avec DuckDB, aucun changement dans Kafka.
**Décision.** Fichiers JSONL, écrits de façon atomique avant le commit.
**Conséquences.** Un message en quarantaine est aussi sûr qu'un message archivé. Le dossier n'est pas purgé : le healthcheck alerte dès qu'un fichier y entre.

## 10. Archives illisibles pour la clé admin — 2026-11-22

**Contexte.** Chez Hetzner, un objet appartient au projet de la clé qui l'a déposé : la clé admin reçoit un refus sur les archives déposées par le serveur.
**Options.** Corriger (déposer avec la clé admin, ou ouvrir des droits) ou accepter.
**Décision.** Accepter.
**Conséquences.** Une clé admin volée ne peut ni lire ni forcer les archives : plus sûr. Pour supprimer une archive un jour, il faudra d'abord ajouter le droit de suppression à la clé serveur dans la bucket policy.

## 9. Sept jours de données sur le serveur — 2026-11-22

**Contexte.** Le disque approchait des 80 %. Toutes les données sont dans S3 et vérifiées.
**Options.** 3, 7 ou 14 jours en local.
**Décision.** 7 jours, raw et v1 : une semaine couvre la couche chaude (features en direct, entraînement du soir, débogage).
**Conséquences.** Disque passé de 51 % à 27 %. Un jour plus ancien se rapatrie depuis S3 ; le v1 se reconstruit depuis le raw.

## 8. Porte qualité par empreinte — 2026-11-17

**Contexte.** La comparaison ligne à ligne (`EXCEPT ALL`) dépassait la mémoire sur les jours de carnet d'ordres.
**Options.** Plus de mémoire, comparaison par morceaux, ou empreinte globale.
**Décision.** Empreinte : nombre de lignes plus somme des hachages de chaque ligne.
**Conséquences.** Mémoire constante, quel que soit le volume. Risque de collision négligeable sur 128 bits.

## 7. Chiffrement : TLS seul — 2026-11-16

**Contexte.** Hetzner ne propose que le chiffrement avec clé fournie par le client (SSE-C).
**Options.** SSE-C (une clé à gérer, et à ne jamais perdre), chiffrement côté client, ou TLS seul.
**Décision.** TLS seul : ce sont des données de marché publiques et non personnelles. La priorité est l'intégrité et la disponibilité, pas la confidentialité.
**Conséquences.** Aucune clé de chiffrement à perdre. Décision à revoir si des données privées entrent dans le projet.

## 6. Rétention illimitée de l'historique — 2026-11-16

**Contexte.** La performance des algorithmes doit être mesurée en fonction de la quantité de données ingérées.
**Décision.** Tout garder jusqu'à la fin de la phase algo.
**Conséquences.** Coût qui grandit avec le temps : à suivre dans le plan de capacité.

## 5. Bronze seul dans S3 — 2026-11-16

**Contexte.** Le v1 se déduit entièrement du raw (preuve de déterminisme du normaliseur).
**Options.** Archiver raw et v1, ou raw seul.
**Décision.** Raw seul : c'est la source de vérité de l'architecture Lambda ; Silver et Gold seront calculés à partir de lui.
**Conséquences.** Moitié moins de stockage. En contrepartie, il faut prouver la reconstruction complète raw → v1.

## 4. Stockage objet : Hetzner Object Storage — 2026-11-16

**Contexte.** Il faut un stockage S3 avec verrouillage en écriture unique (Object Lock).
**Options.** MinIO auto-hébergé (édition communautaire archivée en 2026), Garage (pas d'Object Lock), Cloudflare R2 (pas d'Object Lock compatible S3), Hetzner Object Storage.
**Décision.** Hetzner, dans la même région que le serveur : trafic entrant et interne gratuits.
**Conséquences.** 6,49 € HT par mois, 1 To inclus. Dépendance à un fournisseur, limitée par le protocole S3 standard.

## 3. DuckDB d'abord, Spark en comparatif — 2026-11-05

**Contexte.** Le volume (environ 1,2 Go de raw compacté par jour) tient sur une seule machine.
**Options.** Spark en production, DuckDB en production, ou les deux.
**Décision.** DuckDB en production ; Spark testé sur le PC, avec une comparaison chiffrée.
**Conséquences.** Projet plus léger et moins coûteux. La compétence de calcul distribué est démontrée par le comparatif.

## 2. Horizon intraday — 2026-10-19

**Contexte.** La littérature montre que les indicateurs de flux d'ordres perdent leur pouvoir prédictif directionnel en quelques secondes.
**Options.** Haute fréquence ou intraday.
**Décision.** Intraday, sur des indicateurs agrégés (CVD, OFI, open interest, volatilité).
**Conséquences.** Pas de course à la latence ; des années d'historique Binance utilisables pour les tests.

## 1. Séparer le brut du contrat neutre — 2026-10-19

**Contexte.** Le pipeline doit pouvoir accueillir d'autres exchanges.
**Options.** Normaliser à l'ingestion, ou garder le message brut intact puis normaliser à part.
**Décision.** Topics `*.raw` (message intact) et `*.v1` (contrat neutre) ; seul `exchanges/binance/` connaît Binance.
**Conséquences.** Le v1 peut être recalculé à tout moment depuis le raw. Il faut stocker deux fois les données dans Kafka.
