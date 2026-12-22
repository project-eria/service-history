# ERIA Project - History

Historique des valeurs numériques de la maison (températures, eau, électricité, on/off) :
une seule app consomme les Things, enregistre dans un fichier SQLite et répond aux
graphiques. Les autres apps ne changent pas et ne stockent rien.

## Enregistrement

Chaque entrée de `series` désigne une propriété d'un Thing de `remoteThings` (par son tag) :

- chaque changement est enregistré (observation WebSocket), sauf s'il est plus petit que
  `deadband` ;
- toutes les `heartbeat` (15 min par défaut), chaque propriété est lue et enregistrée,
  changée ou non : un Thing qui ne répond plus laisse un trou visible, et une propriété non
  observable est quand même suivie ;
- une série qui n'a encore donné aucune valeur (Thing absent au démarrage, droits pas encore
  posés) est réessayée chaque minute ;
- un booléen est enregistré 1/0 ;
- un `counter` à 0 est ignoré : c'est une passerelle qui redémarre et ne connaît pas encore
  l'index du compteur.

Trois natures (`kind`) :

- `gauge` (défaut) — température, puissance : les graphiques reçoivent min / max / moyenne ;
- `counter` — index d'eau ou d'énergie : les graphiques reçoivent l'index et la consommation
  depuis le point précédent (un point manqué ne fausse rien) ;
- `angle` — direction du vent, en degrés : les graphiques reçoivent la moyenne circulaire
  (celle de 350° et 10° est 0°, pas 180°), sans min ni max.

Les échantillons sont écrits par lots toutes les 5 s. Toutes les 5 min, la table `hourly`
(min, max, moyenne, dernier, par heure) est mise à jour, puis les échantillons bruts de plus
de `keepRawDays` jours sont effacés (`0` : tout garder) ; les résumés horaires restent.

## Thing `urn:eria:service:history`

- Propriété `series` : les propriétés enregistrées `{thing, property, kind}` (`thing` est
  l'id de la Thing Description).
- Action `query {series: [{thing, property}], from, to?, maxPoints?}` (secondes unix ;
  `to` : maintenant, `maxPoints` : 500, 2000 au plus, 20 séries au plus) → par série
  `{thing, property, kind, columns, points}` :
  - `gauge` : `columns: [t, min, max, avg]` ;
  - `counter` : `columns: [t, last, delta]` ;
  - `angle` : `columns: [t, avg]`.

  La résolution suit la plage : échantillons bruts regroupés pour une plage courte, table
  horaire au-delà (ou quand le brut a été effacé).

  Les dates sont des instants (secondes unix, donc UTC) : l'affichage les met à l'heure
  locale. Les regroupements d'un jour ou plus sont des jours entiers de la `location` de la
  config, de minuit à minuit, y compris les jours de changement d'heure (23 ou 25 h).

## Droits (AUTH-DESIGN §2.11)

- **Enregistrer** : un droit de lecture `thing:<id>:read` par Thing enregistré, déclaré dans
  `eria-app.yml` et accepté au déploiement ; il suffit, la table des personnes du Thing n'est
  pas consultée. Une série est rangée sous l'id que l'inventaire du coordinateur donne à
  l'adresse lue ; si la TD lue y déclare un autre id, rien n'est enregistré.
- **Se servir de l'historique** : la table ordinaire du Thing `urn:eria:service:history`
  (`action/query/invoke`, `property/series/read`), réglée dans l'écran « Droits ».
- **Voir une série** : la règle de lecture actuelle de la personne sur la propriété du Thing
  d'origine, rejouée par service-history avec le jeton de l'appelant et la table du Thing
  (relue toutes les 30 s, refusée sans réponse valide de `auth` depuis 5 min) ; les droits
  d'aujourd'hui valent pour tout le passé. Une série refusée, ou jamais enregistrée, répond
  `{thing, property, refused: true}` ; `series` ne liste que les séries lisibles et n'est pas
  observable. Aucune série pour une app en v1, ni hors mode normal ; une garde inactive
  (sans keyset) ne filtre rien. Les refus sont journalisés (`guard.history`) ; les appels de
  `query`, déclarée `safe`, sont regroupés par heure dans le journal.

## Analyse

Le fichier `history.db` se lit tel quel avec `sqlite3`, pandas ou DuckDB
(`ATTACH 'history.db' (TYPE sqlite)`) : tables `series`, `samples (series, ts, value)` et
`hourly`.
