
# Surveillance proactive des échecs dans Microsoft Fabric : alertes Teams et courriel détaillées, et rapport Power BI


*Par Franck Mercier — 8 décembre 2026*


![alt text](Pictures/01.png)
> 📸 **[CAPTURE 00 — Image de couverture]** *Une carte d'alerte Teams « Échec Fabric » à côté du rapport Power BI des échecs.*

---

## En bref

Chaque matin, les équipes de données ouvrent le Monitoring hub de Fabric pour découvrir ce qui a échoué pendant la nuit. Ce guide montre comment être prévenu **automatiquement, quelques minutes après l'erreur**, sur Teams et par courriel, avec :

- l'**heure de début** et l'**heure de l'erreur**, en heure locale ;
- le **détail précis de l'erreur** : activité en échec, code, message complet, erreur relançable ou non ;
- l'**emplacement** de l'artefact (espace de travail, type) et un **lien direct** pour l'ouvrir ;
- un **rapport Power BI** qui présente l'historique des exécutions et des échecs.

La solution couvre les **pipelines**, les **notebooks**, les **Dataflows Gen2** et les **rafraîchissements de modèles sémantiques** de plusieurs espaces de travail. Elle utilise uniquement des composants natifs de Fabric : la surveillance de l'espace de travail, un Eventhouse, un notebook Python, Activator et Power BI.

**Délai de bout en bout observé : environ 6 minutes et demie** entre l'échec d'un pipeline et la réception de la carte Teams. Il faut compter 5 à 15 minutes selon le moment où l'échec survient dans les cycles de 5 minutes.

> ℹ️ Les noms techniques (tables, colonnes, fonctions) sont en anglais. Le code est ainsi identique dans les versions française et anglaise de ce guide.

---

## Sommaire

- [Surveillance proactive des échecs dans Microsoft Fabric : alertes Teams et courriel détaillées, et rapport Power BI](#surveillance-proactive-des-échecs-dans-microsoft-fabric--alertes-teams-et-courriel-détaillées-et-rapport-power-bi)
  - [En bref](#en-bref)
  - [Sommaire](#sommaire)
  - [1. Architecture](#1-architecture)
    - [Pourquoi un notebook d'enrichissement ?](#pourquoi-un-notebook-denrichissement-)
  - [2. Prérequis et conventions de nommage](#2-prérequis-et-conventions-de-nommage)
    - [Prérequis](#prérequis)
    - [Conventions de nommage utilisées](#conventions-de-nommage-utilisées)
  - [3. Étape 0 : paramètres du locataire](#3-étape-0--paramètres-du-locataire)
  - [4. Étape 1 : créer le hub de surveillance](#4-étape-1--créer-le-hub-de-surveillance)
  - [5. Étape 2 : connecter les espaces sources](#5-étape-2--connecter-les-espaces-sources)
  - [6. Étape 3 : vérifier que la télémétrie arrive](#6-étape-3--vérifier-que-la-télémétrie-arrive)
  - [7. Étape 4 : créer des artefacts de test qui échouent](#7-étape-4--créer-des-artefacts-de-test-qui-échouent)
    - [7.1 Pipeline `PL_Test_Fail` : fichier attendu absent (Caldova\_Fresh)](#71-pipeline-pl_test_fail--fichier-attendu-absent-caldova_fresh)
    - [7.2 Notebook `NB_Test_Fail` : fichier absent (Caldova\_Fresh)](#72-notebook-nb_test_fail--fichier-absent-caldova_fresh)
    - [7.3 Dataflow Gen2 `DF_Test_Fail` : données sans date valide (Caldova\_FineCheese)](#73-dataflow-gen2-df_test_fail--données-sans-date-valide-caldova_finecheese)
    - [7.4 Modèle sémantique `SM_Test_Fail` : table source renommée (Caldova\_FineCheese)](#74-modèle-sémantique-sm_test_fail--table-source-renommée-caldova_finecheese)
  - [8. Étape 5 : Eventhouse EH\_OpsHub, table et fonctions](#8-étape-5--eventhouse-eh_opshub-table-et-fonctions)
  - [9. Étape 6 : notebook d'enrichissement NB\_Ops\_Enrich](#9-étape-6--notebook-denrichissement-nb_ops_enrich)
    - [Cellule 1 : paramètres](#cellule-1--paramètres)
    - [Cellule 2 : fonctions utilitaires et découverte des bases](#cellule-2--fonctions-utilitaires-et-découverte-des-bases)
    - [Cellule 3 : lecture des exécutions terminées et de l'activité en échec](#cellule-3--lecture-des-exécutions-terminées-et-de-lactivité-en-échec)
    - [Cellule 4 : enrichissement (message d'erreur, lien) et écriture dans OpsRuns](#cellule-4--enrichissement-message-derreur-lien-et-écriture-dans-opsruns)
    - [Cellule 5 : rafraîchissements de modèles sémantiques](#cellule-5--rafraîchissements-de-modèles-sémantiques)
    - [Première exécution](#première-exécution)
    - [Planifier le notebook (indispensable)](#planifier-le-notebook-indispensable)
  - [10. Étape 7 : alertes Activator par courriel et Teams](#10-étape-7--alertes-activator-par-courriel-et-teams)
    - [10.1 Requête d'alerte](#101-requête-dalerte)
    - [10.2 Règle courriel](#102-règle-courriel)
    - [10.3 Règle Teams](#103-règle-teams)
    - [10.4 Résultat](#104-résultat)
  - [11. Étape 8 : rapport Power BI des échecs](#11-étape-8--rapport-power-bi-des-échecs)
    - [11.1 Créer le rapport depuis le Queryset](#111-créer-le-rapport-depuis-le-queryset)
    - [11.2 Rendre le lien cliquable](#112-rendre-le-lien-cliquable)
    - [11.3 Construire les pages avec Copilot (facultatif)](#113-construire-les-pages-avec-copilot-facultatif)
    - [11.4 Finitions manuelles (environ 5 minutes)](#114-finitions-manuelles-environ-5-minutes)
  - [12. Étape 9 : validation de bout en bout](#12-étape-9--validation-de-bout-en-bout)
  - [13. Bonus : le diagnostic assisté par IA (Investigate)](#13-bonus--le-diagnostic-assisté-par-ia-investigate)
  - [14. Dépannage : les pièges rencontrés](#14-dépannage--les-pièges-rencontrés)
  - [15. Limites et passage en production](#15-limites-et-passage-en-production)
  - [16. Pour aller plus loin](#16-pour-aller-plus-loin)
  - [17. Glossaire](#17-glossaire)
  - [18. Références](#18-références)

---

## 1. Architecture

![alt text](Pictures/02.png)
> 📸 **[CAPTURE 01 — Schéma d'architecture]** *Diagramme du flux complet : espaces sources → hub → NB_Ops_Enrich → OpsRuns → Activator / Power BI.*

```
Espaces sources (Caldova_Fresh, Caldova_FineCheese)
   │  pipelines, notebooks, Dataflows Gen2, modèles sémantiques
   ▼
Surveillance de l'espace de travail ── environ 5 min ──► Eventhouse du hub (une base KQL par espace)
                                                              │
                                                              ▼  toutes les 5 min
                                     NB_Ops_Enrich (notebook Python)
                                     · 1 ligne par exécution terminée
                                     · activité en échec (pipelines)
                                     · message d'erreur exact (API Fabric)
                                     · rafraîchissements de modèles (API Power BI)
                                     · lien direct vers l'artefact
                                                              │
                                                              ▼
                                           EH_OpsHub.OpsRuns (historique, 365 jours)
                                              │                         │
                                              ▼ toutes les 5 min        ▼
                                    Activator (ACT_Fabric_Ops)     Rapport Power BI
                                    → courriel + Teams             (RPT_Fabric_Ops)
```

| Composant | Rôle | Emplacement |
|---|---|---|
| Surveillance de l'espace de travail | Collecte les événements d'exécution de chaque espace source | Paramètres de chaque espace |
| Hub de surveillance `Monitoring_item_Caldova_Monitoring` | Centralise la télémétrie de tous les espaces dans un Eventhouse | Caldova_Monitoring |
| Eventhouse `EH_OpsHub` | Historique enrichi (`OpsRuns`) et fonctions KQL | Caldova_Monitoring |
| Notebook `NB_Ops_Enrich` | Déduplique, enrichit et ajoute un lien direct, toutes les 5 min | Caldova_Monitoring |
| Activator `ACT_Fabric_Ops` | Envoie une alerte par courriel et Teams pour chaque nouvel échec | Caldova_Monitoring |
| Rapport `RPT_Fabric_Ops` | Présente l'historique, les tendances et le détail des erreurs | Caldova_Monitoring |

### Pourquoi un notebook d'enrichissement ?

Les tables brutes de la surveillance ne suffisent pas à produire une alerte exploitable. Nos tests l'ont montré sur quatre points :

- **Le message d'erreur peut être vide.** Pour une activité *Fail* de pipeline, les colonnes `ErrorCode` et `ErrorMessage` de la table d'activités étaient vides. Le vrai message n'est disponible qu'au niveau de l'**API Fabric** (`failureReason` de l'instance de job).
- **Une exécution produit plusieurs lignes** (NotStarted, InProgress, Failed). Sans déduplication, une alerte part à chaque état.
- **Aucune table ne fournit de lien direct** vers l'artefact.
- **Les modèles sémantiques n'apparaissent pas dans la table des jobs** (`ItemJobEventLogs`). Leurs rafraîchissements sont journalisés dans `SemanticModelLogs`, et le message d'erreur exact n'est disponible que dans l'**historique des rafraîchissements** de l'API Power BI.

Le notebook comble ces quatre manques et écrit **une ligne propre par exécution terminée** dans `OpsRuns`. Les alertes et le rapport lisent tous les deux cette table.

---

## 2. Prérequis et conventions de nommage

### Prérequis

| Prérequis | Détail |
|---|---|
| Capacité Fabric | Une capacité d'essai suffit pour la surveillance, les alertes et le rapport. **Copilot dans Power BI exige une capacité payante F2 ou plus** (voir l'étape 8). |
| Administrateur Fabric | Nécessaire pour activer deux paramètres du locataire (étape 0). |
| Administrateur des espaces | Vous devez être **administrateur** du hub et de chaque espace source. |
| Même région | Placez le hub et les espaces sources sur des capacités de la **même région Azure**. Ce guide a été validé avec tous les espaces dans la même région. |
| Teams et courriel | Les destinataires des alertes doivent avoir une boîte courriel et Teams. |

### Conventions de nommage utilisées

| Élément | Nom |
|---|---|
| Espace hub | `Caldova_Monitoring` |
| Espaces sources | `Caldova_Fresh`, `Caldova_FineCheese` |
| Hub de surveillance | `Monitoring_item_Caldova_Monitoring` (nom attribué automatiquement) |
| Eventhouse d'historique | `EH_OpsHub` (base KQL `EH_OpsHub`) |
| Table d'historique | `OpsRuns` |
| Fonctions KQL | `OpsFailures()`, `OpsRunsReport()` |
| Notebook d'enrichissement | `NB_Ops_Enrich` |
| Activator | `ACT_Fabric_Ops` |
| Règles d'alerte | `ALR_Fabric_Failure_Email`, `ALR_Fabric_Failure_Teams` |
| Rapport | `RPT_Fabric_Ops` |
| Lakehouses de test | `LH_Fresh`, `LH_FineCheese` |
| Artefacts de test | `PL_Test_Fail`, `NB_Test_Fail`, `DF_Test_Fail`, `SM_Test_Fail` |

> 💡 Toutes les heures locales de ce guide utilisent le fuseau `America/Toronto` (heure de l'Est). Pour un autre fuseau, remplacez cette valeur dans les fonctions KQL.

---

## 3. Étape 0 : paramètres du locataire

Ouvrez le **portail d'administration** → **Tenant settings** et activez **les deux** paramètres suivants :

| Paramètre | Effet |
|---|---|
| **Workspace admins can turn on monitoring for their workspaces** | Permet aux administrateurs d'espace d'activer la surveillance (création des éléments). |
| **Allow monitoring data collection** | Autorise la **collecte** des données. Activez-le pour toute l'organisation ou pour un groupe de sécurité. |

![alt text](Pictures/03.png)

> 📸 **[CAPTURE 02]** *Portail d'administration → Tenant settings : « Workspace admins can turn on monitoring for their workspaces » activé « Allow monitoring data collection » activé, puis Apply.*



> ⚠️ **Le piège principal de ce guide.** Si seul le premier paramètre est actif, toute l'infrastructure est créée (hub, Eventhouse, bases KQL), mais **aucune donnée n'est collectée**. Les tables restent vides, les paramètres du hub affichent **Status : Disabled**, et le seul indice est une notification **« Unable to update diagnostic data collection »**. Activez les deux paramètres **avant** de commencer.

Après un changement de paramètre du locataire, la prise en compte peut demander quelques minutes.

---

## 4. Étape 1 : créer le hub de surveillance

1. Créez l'espace **Caldova_Monitoring** sur une capacité Fabric.
2. Ouvrez **Workspace settings** → onglet **Monitoring**.
3. Activez la surveillance en créant l'élément de surveillance **dans cet espace**.
4. Réglez les options comme suit :

| Option | Valeur | Pourquoi |
|---|---|---|
| Diagnostic data collection | ✅ Coché | Alimente les tables de journaux. |
| AI powered investigations | ✅ Coché | Active le bouton **Investigate** (voir la section 13). |
| Custom endpoint | ❌ Décoché | En préversion, il ne peut être activé **qu'à la création**. Décidez maintenant ; ce guide n'en a pas besoin. |

5. Cliquez sur **Save**.

![alt text](Pictures/04.png)

> 📸 **[CAPTURE 03]** *Caldova_Monitoring → Workspace settings → Monitoring : options avant le clic sur Save.*

**Résultat attendu :** l'espace contient maintenant `Monitoring_item_Caldova_Monitoring` et ses composants (Eventhouse, base KQL, EventStream, Activator, Operations agent).


![alt text](Pictures/05.png)
> 📸 **[CAPTURE 04]** *Liste des éléments de Caldova_Monitoring après la création du hub.*




**Vérification :** dans Workspace settings → Monitoring, le statut doit indiquer **Enabled** avec la capacité **Diagnostic data collection**.
![alt text](Pictures/06.png)
> 📸 **[CAPTURE 05]** *Workspace settings → Monitoring : Status Enabled, Diagnostic data collection.*

> ℹ️ Le bouton **Open** de l'élément de surveillance n'ouvre pas de page de configuration. Pour modifier les réglages, passez par **Workspace settings → Monitoring → Manage settings**.
>
> ℹ️ Une fois l'agent d'opérations (Operations agent) activé, il ne peut plus être désactivé.

---

## 5. Étape 2 : connecter les espaces sources

Répétez cette étape pour **chaque** espace à surveiller : Caldova_Fresh, puis Caldova_FineCheese.

1. Ouvrez l'espace source → **Workspace settings** → **Monitoring**.
2. Activez la surveillance et choisissez **Monitoring item in another workspace**.
3. Sélectionnez **Monitoring_item_Caldova_Monitoring**.
4. Réglez les options :
   - **Diagnostic data collection** : ✅ coché ;
   - **AI powered investigations** : ✅ coché. Ne le décochez pas, sinon le bouton Investigate disparaît pour cet espace ;
   - **Custom endpoint** : ❌ décoché.
5. Cliquez sur **Save**.
![alt text](Pictures/07.png)
> 📸 **[CAPTURE 06]** *Caldova_Fresh → Workspace settings → Monitoring : « Monitoring item in another workspace » → Monitoring_item_Caldova_Monitoring.*

**Résultat attendu :**

| Où | Ce qui apparaît |
|---|---|
| Espace source | Un élément local `Monitoring_item_Caldova_Fresh` (Activator, EventStream, Operations agent). **Il n'a pas d'Eventhouse, c'est normal** : les données vont dans le hub. |
| Eventhouse du hub | Une nouvelle base KQL par espace : `Caldova_Fresh_Monitoring_item_Caldova_Fresh_Database` |
![alt text](Pictures/08.png)
> 📸 **[CAPTURE 07]** *Caldova_Fresh : l'élément local Monitoring_item_Caldova_Fresh.*
![alt text](Pictures/09.png)
> 📸 **[CAPTURE 08]** *Eventhouse du hub : une base KQL par espace connecté.*

> ⚠️ **N'ajoutez pas vos propres règles dans les Activators créés automatiquement** par la surveillance. Ils sont gérés par le hub. Vos règles iront dans un Activator dédié (étape 7).
>
> ⚠️ **La surveillance ne reprend pas l'historique.** Seules les exécutions **postérieures** à l'activation sont collectées. Il faut compter environ **5 minutes** de latence d'ingestion.

---

## 6. Étape 3 : vérifier que la télémétrie arrive

1. Lancez n'importe quel pipeline dans un espace source et attendez environ 5 à 10 minutes.
2. Dans Caldova_Monitoring, ouvrez la base KQL du hub → **Query with code** (ou créez un KQL Queryset).
3. Listez les bases :

```kusto
.show databases
| project DatabaseName
```

4. Interrogez les journaux de jobs de tous les espaces :

```kusto
union isfuzzy=true
    database("Caldova_Fresh_Monitoring_item_Caldova_Fresh_Database").ItemJobEventLogs,
    database("Caldova_FineCheese_Monitoring_item_Caldova_FineCheese_Database").ItemJobEventLogs
| where Timestamp > ago(1d)
| summarize arg_max(Timestamp, *) by JobInstanceId
| project Timestamp, WorkspaceName, ItemName, ItemKind, JobType, JobInvokeType, JobStatus, JobInstanceId
| order by Timestamp desc
```
![alt text](Pictures/10.png)
> 📸 **[CAPTURE 09]** *Résultat de la requête ItemJobEventLogs avec au moins une exécution.*

**Valeurs observées pendant nos tests :**

| Colonne | Valeurs |
|---|---|
| `ItemKind` | `Pipeline`, `SynapseNotebook`, `DataFlow` (Dataflow Gen2) |
| `JobType` | `Pipeline`, `RunNotebookInteractive` (exécution interactive d'un notebook, exclue par la suite) |
| `JobInvokeType` | `Manual`, `Scheduled` |
| `JobStatus` | `NotStarted` → `InProgress` → `Failed` (ou statut de succès) |
| `JobInstanceId` | Identique pour tous les états d'une même exécution. `JobEndTime` n'est renseigné que sur la ligne finale. |

> ℹ️ **Les modèles sémantiques n'apparaissent pas dans `ItemJobEventLogs`.** Leurs rafraîchissements sont journalisés dans la table `SemanticModelLogs` de la même base. La cellule 5 du notebook (étape 6) s'en charge.

> 💡 **Si toutes les tables sont vides**, exécutez `.show tables details` : 0 ligne partout signifie presque toujours que le paramètre **Allow monitoring data collection** est désactivé (étape 0).

---

## 7. Étape 4 : créer des artefacts de test qui échouent

Pour valider la chaîne, il faut des échecs **réalistes et reproductibles**. Les quatre artefacts ci-dessous simulent des incidents fréquents : fichier attendu absent, données sans date valide et table source renommée sous un modèle sémantique.

### 7.1 Pipeline `PL_Test_Fail` : fichier attendu absent (Caldova_Fresh)

**Préparation :** créez le lakehouse **LH_Fresh** et un dossier vide `Files/landing`.

Créez le pipeline **PL_Test_Fail**. Dans l'onglet **Variables** du pipeline, ajoutez la variable `v_FileName` de type **String**.

| # | Activité | Type | Réglages |
|---|---|---|---|
| 1 | `SET_FileName` | Set variable | Variable `v_FileName` = expression ci-dessous (A) |
| 2 | `GM_CheckFile` | Get Metadata | Connexion : **LH_Fresh**. Root folder : **Files**. Dossier : `landing`. Nom de fichier : `@variables('v_FileName')`. Field list : **Exists** |
| 3 | `If_FileMissing` | If Condition | Expression (B) |
| 3a | `FAIL_FileMissing` | Fail (branche **True**) | Code d'erreur : `FILE_MISSING_001`. Message : expression (C) |
| 3b | `Wait1` | Wait (branche **False**) | 1 seconde |

**(A) Nom du fichier attendu :**
```
@concat('ventes_', formatDateTime(utcNow(), 'yyyyMMdd'), '.csv')
```

**(B) Condition :**
```
@not(activity('GM_CheckFile').output.exists)
```

**(C) Message d'erreur :**
```
@concat('Fichier attendu absent : Files/landing/', variables('v_FileName'), ' | Pipeline : ', pipeline().PipelineName, ' | RunId : ', pipeline().RunId, ' | Verifie a (UTC) : ', utcNow())
```

Pour modifier la branche True de l'If Condition, cliquez sur l'icône crayon de la branche : un sous-canevas s'ouvre.
![alt text](Pictures/11.png)
> 📸 **[CAPTURE 10]** *Canevas de PL_Test_Fail : SET_FileName → GM_CheckFile → If_FileMissing.*
>
> 
![alt text](Pictures/12.png)
> 📸 **[CAPTURE 11]** *Branche True : activité Fail avec le code FILE_MISSING_001 et le message dynamique.*

> ⚠️ **Deux pièges fréquents :**
> - Les noms d'activités sont **sensibles à la casse** dans les expressions : `activity('GM_CheckFile')` ne trouve pas une activité nommée `GM_Checkfile`.
> - `pipeline().PipelineName` renvoie le **nom** du pipeline ; `pipeline().Pipeline` renvoie son **ID**.

Enregistrez et lancez le pipeline (**Run**). Il doit échouer sur `FAIL_FileMissing`.
![alt text](Pictures/13.png)
> 📸 **[CAPTURE 12]** *Monitoring hub : PL_Test_Fail en Failed.*

### 7.2 Notebook `NB_Test_Fail` : fichier absent (Caldova_Fresh)

Créez un notebook **Python**, attachez **LH_Fresh** comme lakehouse par défaut et collez :

```python
import os
from datetime import datetime, timezone

chemin = f"/lakehouse/default/Files/landing/clients_{datetime.now(timezone.utc):%Y%m%d}.csv"

if not os.path.exists(chemin):
    raise FileNotFoundError(f"FILE_MISSING_002 - Fichier attendu absent : {chemin}")

print("Fichier présent :", chemin)
```

> ⚠️ **Ne testez pas en exécutant la cellule manuellement : planifiez le notebook ou lancez-le depuis un pipeline.** Une exécution interactive apparaît comme **Stopped** (JobType `RunNotebookInteractive`) et non comme Failed. La solution l'exclut volontairement. Déclenchez le notebook avec une **planification** (menu **…** → **Schedule**, par exemple toutes les 10 minutes), puis désactivez-la après le premier échec. Vous pouvez aussi l'appeler depuis un pipeline.
![alt text](Pictures/15.png)
> 📸 **[CAPTURE 13]** *Monitoring hub : exécution planifiée de NB_Test_Fail en Failed.*

### 7.3 Dataflow Gen2 `DF_Test_Fail` : données sans date valide (Caldova_FineCheese)

Ce dataflow simule l'arrivée d'un lot de fromages. Un **contrôle qualité** vérifie que chaque ligne a une date de production valide. S'il en manque une, l'actualisation s'arrête avec un code et un message explicites, au lieu de charger des données incomplètes.

On procède en **deux temps**, car **on ne peut pas configurer une destination sur une requête en erreur** :
1. une première exécution réussie, qui permet de configurer la destination ;
2. l'activation de l'erreur.

**Phase 1 : exécution réussie**

1. Dans Caldova_FineCheese, créez le lakehouse **LH_FineCheese**.
2. **New item** → **Dataflow Gen2** → nom **DF_Test_Fail** (gardez l'option CI/CD si elle est proposée).
3. **Get data** → **Blank query**, puis collez :

```powerquery
let
    // Mettre à true pour simuler un fichier avec des dates manquantes ou invalides
    SimulateFailure = false,

    Source = #table(
        type table [LotId = text, Fromage = text, DateProduction = text, PoidsKg = number],
        {
            {"L-001", "Brie",      "2026-12-01", 12.5},
            {"L-002", "Camembert", "2026-12-02",  8.2},
            {"L-003", "Oka",       if SimulateFailure then "" else "2026-12-03", 15.0},
            {"L-004", "Cheddar",   if SimulateFailure then "2026-13-45" else "2026-12-03", 20.0}
        }),

    // Conversion contrôlée : une date absente ou invalide donne null
    WithDate = Table.AddColumn(Source, "DateProd",
        each try Date.FromText([DateProduction], [Format = "yyyy-MM-dd", Culture = "en-US"]) otherwise null,
        type nullable date),

    InvalidRows = Table.SelectRows(WithDate, each [DateProd] = null),
    InvalidCount = Table.RowCount(InvalidRows),

    Result =
        if InvalidCount > 0 then
            error Error.Record(
                "DATE_INVALID_001",
                "Controle qualite echoue : " & Text.From(InvalidCount)
                    & " ligne(s) sans date de production valide. Lots : "
                    & Text.Combine(InvalidRows[LotId], ", ")
                    & " | Dataflow : DF_Test_Fail | Espace : Caldova_FineCheese",
                [Controle = "DateProduction", NbLignes = InvalidCount])
        else
            Table.RemoveColumns(WithDate, {"DateProduction"})
in
    Result
```

4. Renommez la requête **Lots_Fromage**. L'aperçu doit afficher 4 lignes.
5. **Data destination** → **Lakehouse** → **LH_FineCheese** → **New table** `Lots_Fromage`. Choisissez **Update method : Replace**, validez le mappage, puis **Save settings**.
6. **Save and run.** L'historique des actualisations doit indiquer **Succeeded**.
![alt text](Pictures/14.png)
> 📸 **[CAPTURE 14]** *Éditeur Dataflow Gen2 : requête Lots_Fromage et destination LH_FineCheese configurée.*

**Phase 2 : provoquer l'échec**

1. Remplacez `SimulateFailure = false` par **`SimulateFailure = true`**.
2. L'aperçu affiche l'erreur **DATE_INVALID_001**. C'est voulu : enregistrez quand même.
3. **Save and run.** L'historique doit indiquer **Failed**, avec le message *« Controle qualite echoue : 2 ligne(s) sans date de production valide. Lots : L-003, L-004 »*.
![alt text](Pictures/16.png)
> 📸 **[CAPTURE 15]** *Historique d'actualisation de DF_Test_Fail : Failed avec le message DATE_INVALID_001.*

> 💡 Après vos tests, remettez `SimulateFailure = false` pour arrêter les alertes.

### 7.4 Modèle sémantique `SM_Test_Fail` : table source renommée (Caldova_FineCheese)

Ce test simule un incident fréquent : une table **renommée ou supprimée en amont**, qui casse le rafraîchissement d'un modèle sémantique **Direct Lake**. Tout se fait dans le portail.

**Préparation : la table source**

1. Créez localement un fichier `sm_test_lots.csv` :

```csv
LotId,Fromage,DateProd,Poids_kg
L-001,Brie,2026-11-28,12.5
L-002,Camembert,2026-11-29,8.2
L-003,Cheddar,2026-11-30,20.0
```

2. Dans **LH_FineCheese** → **Files** → **Upload** → **Upload files** → sélectionnez le fichier.
3. Sur le fichier : menu **…** → **Load to Tables** → **New table** → nom `sm_test_lots` → **Load**.

**Phase 1 : modèle et rafraîchissement réussi**

1. Dans LH_FineCheese, cliquez sur **New semantic model** → nom **SM_Test_Fail**, espace **Caldova_FineCheese** → cochez `sm_test_lots` → **Confirm**.
2. Dans l'espace, menu **…** de SM_Test_Fail → **Refresh now**.
3. Menu **…** → **Settings** → **Refresh history** : le statut doit être **Completed**.

![alt text](Pictures/SM_01.png)
> 📸 **[CAPTURE 16]** *SM_Test_Fail → Refresh history : rafraîchissement Completed (phase 1).*

**Phase 2 : provoquer l'échec**

1. Dans LH_FineCheese → **Tables** → `sm_test_lots` → **…** → **Rename** → `sm_test_lots_old`.
2. Sur SM_Test_Fail : **Refresh now**.
3. **Refresh history** doit afficher **Failed**, avec un message du type *« We cannot access the source Delta table 'sm_test_lots'… Either the source Delta table does not exist, or you don't have access permissions »*.

![alt text](Pictures/SM_02.png)
> 📸 **[CAPTURE 17]** *SM_Test_Fail → Refresh history : plusieurs lignes Failed et le message « We cannot access the source Delta table… » (phase 2).*

> ⚠️ **Plusieurs échecs pour un seul clic, c'est normal.** Tant que la table manque, Direct Lake réessaie toute seule. Lors de nos tests, l'historique a enregistré **10 échecs en 90 secondes** (environ un toutes les 10 secondes), tous avec le code `DirectLake_TableNotFound`. La requête d'alerte de l'étape 7 les regroupe en **une seule alerte par artefact**.

**Vérification dans le hub (après environ 5 minutes)** : dans le Queryset du hub, exécutez :

```kusto
database("Caldova_FineCheese_Monitoring_item_Caldova_FineCheese_Database").SemanticModelLogs
| where Timestamp > ago(1h)
| where ItemName == "SM_Test_Fail"
| where OperationName == "CommandBegin" or Level =~ "Error"
| project Timestamp, OperationName, Level, Status, Texte = substring(EventText, 0, 300)
| order by Timestamp asc
```

**Résultat attendu :** une ligne `CommandBegin` dont le texte contient `<Refresh`, suivie de lignes `Error` (Level **Error**, Status **Failed**) qui nomment la table Delta introuvable.

![alt text](Pictures/31.png)
> 📸 **[CAPTURE 18]** *Résultat de la requête SemanticModelLogs : une ligne CommandBegin suivie de lignes Error.*

> ℹ️ **Il n'y a pas de ligne `CommandEnd` quand le rafraîchissement échoue** : ce sont les lignes `Error` qui la remplacent. Un filtre sur `CommandEnd` seul raterait donc tous les échecs.
>
> 💡 Après vos tests, renommez la table en `sm_test_lots`, puis **Refresh now** : le statut redevient **Completed** et les nouvelles tentatives s'arrêtent.

---

## 8. Étape 5 : Eventhouse EH_OpsHub, table et fonctions

On crée un **nouvel Eventhouse dédié** plutôt que d'écrire dans celui du hub. Celui du hub est géré automatiquement par la surveillance ; le vôtre reste sous votre contrôle (schéma, rétention, fonctions).

1. Dans **Caldova_Monitoring** : **New item** → **Eventhouse** → **EH_OpsHub**. Une base KQL du même nom est créée automatiquement.
2. Ouvrez la base **EH_OpsHub** → **Query with code**.
3. Exécutez les commandes ci-dessous **une par une** : sélectionnez chaque bloc, puis **Run**.

**3.1 Table d'historique**

```kusto
.create-merge table OpsRuns (
    DetectedUtc: datetime,
    ItemKind: string,
    ItemName: string,
    ItemId: string,
    WorkspaceName: string,
    WorkspaceId: string,
    CapacityId: string,
    JobInstanceId: string,
    JobType: string,
    InvokeType: string,
    Status: string,
    ExecutedById: string,
    StartUtc: datetime,
    EndUtc: datetime,
    DurationSec: real,
    FailedActivity: string,
    FailedActivityType: string,
    FailureType: string,
    ErrorCode: string,
    ErrorMessage: string,
    IsRetriable: bool,
    ItemUrl: string
)
```

> ⚠️ **L'ordre des colonnes est important.** Le notebook ingère du CSV par position : ne réorganisez pas cette liste.

**3.2 Rétention de 365 jours**

```kusto
.alter-merge table OpsRuns policy retention softdelete = 365d
```

**3.3 Fonction `OpsFailures()` : échecs en heure locale (utilisée par les alertes)**

```kusto
.create-or-alter function with (folder = "Ops", docstring = "Échecs enrichis en heure locale")
OpsFailures() {
    OpsRuns
    | where Status == "Failed"
    | extend StartLocal = datetime_utc_to_local(StartUtc, "America/Toronto"),
             EndLocal   = datetime_utc_to_local(EndUtc,   "America/Toronto")
}
```

> ℹ️ Cette fonction ne fait **pas** d'agrégation. C'est volontaire : la requête d'alerte utilise `ingestion_time()`, qui ne fonctionne que sur des lignes non agrégées.

**3.4 Fonction `OpsRunsReport()` : source du rapport Power BI**

```kusto
.create-or-alter function with (folder = "Report", docstring = "Source du rapport Power BI")
OpsRunsReport() {
    OpsRuns
    | summarize arg_max(DetectedUtc, *) by JobInstanceId
    | extend StartLocal = datetime_utc_to_local(StartUtc, "America/Toronto"),
             EndLocal   = datetime_utc_to_local(EndUtc,   "America/Toronto")
    | extend DateLocal    = startofday(StartLocal),
             HourLocal    = hourofday(StartLocal),
             IsFailure    = Status == "Failed",
             ShortMessage = iff(strlen(ErrorMessage) > 150,
                                strcat(substring(ErrorMessage, 0, 150), "…"), ErrorMessage)
}
```
![alt text](Pictures/17.png)
> 📸 **[CAPTURE 19]** *EH_OpsHub : table OpsRuns et dossiers de fonctions Ops / Report dans l'explorateur.*

---

## 9. Étape 6 : notebook d'enrichissement NB_Ops_Enrich

Dans **Caldova_Monitoring**, créez un notebook **Python** (pas PySpark) nommé **NB_Ops_Enrich**, avec **5 cellules**. Il n'a pas besoin de lakehouse.

### Cellule 1 : paramètres

```python
# ---------- Paramètres ----------
HUB_WS_ID    = "<ID de l'espace Caldova_Monitoring>"   # GUID visible dans l'URL : /groups/<ID>/...
MON_EH_NAME  = "Monitoring_item_Caldova_Monitoring_Eventhouse"   # Eventhouse du hub (vérifier le nom exact)
OPS_EH_NAME  = "EH_OpsHub"
OPS_DB       = "EH_OpsHub"

LOOKBACK_MIN = 1440            # 1440 (24 h) pour la 1re exécution, puis 30

EXCLUDE_JOBTYPES   = ["RunNotebookInteractive"]   # exécutions interactives de notebook
SKIP_SUCCESS_ITEMS = ["NB_Ops_Enrich"]            # ne pas historiser les succès de ces éléments
```
![alt text](Pictures/18.png)
> 📸 **[CAPTURE 20]** *définition des paramètres.*

### Cellule 2 : fonctions utilitaires et découverte des bases

```python
import io, csv, json, requests
from datetime import datetime, timezone
import sempy.fabric as fabric
import notebookutils

fab = fabric.FabricRestClient()

def list_all(path):
    """Appel REST Fabric paginé (continuationUri)."""
    out, url = [], path
    while url:
        r = fab.get(url)
        r.raise_for_status()
        j = r.json()
        out += j.get("value", [])
        url = j.get("continuationUri")
    return out

_token = None
def kusto_token(uri):
    global _token
    if _token is None:
        try:
            _token = notebookutils.credentials.getToken("kusto")
        except Exception:
            _token = notebookutils.credentials.getToken(uri)
    return _token

def kql(uri, db, csl, mgmt=False):
    """Exécute une requête (ou une commande de gestion) KQL et renvoie une liste de dict."""
    endpoint = f"{uri}/v1/rest/{'mgmt' if mgmt else 'query'}"
    r = requests.post(
        endpoint,
        headers={"Authorization": f"Bearer {kusto_token(uri)}",
                 "Content-Type": "application/json; charset=utf-8"},
        data=json.dumps({"db": db, "csl": csl}).encode("utf-8"),
        timeout=300)
    if r.status_code >= 400:
        raise RuntimeError(f"KQL {r.status_code} : {r.text[:1500]}")
    t = r.json()["Tables"][0]
    cols = [c["ColumnName"] for c in t["Columns"]]
    return [dict(zip(cols, row)) for row in t["Rows"]]

# Découverte des Eventhouses et des bases KQL du hub
ehs = list_all(f"v1/workspaces/{HUB_WS_ID}/eventhouses")

def eh_info(name):
    eh = next((e for e in ehs if e["displayName"] == name), None)
    if eh is None:
        raise ValueError(f"Eventhouse introuvable : {name}. Disponibles : {[e['displayName'] for e in ehs]}")
    return eh["id"], eh["properties"]["queryServiceUri"]

MON_EH_ID, MON_URI = eh_info(MON_EH_NAME)
_, OPS_URI = eh_info(OPS_EH_NAME)

dbs = list_all(f"v1/workspaces/{HUB_WS_ID}/kqlDatabases")
MON_DBS = sorted(d["displayName"] for d in dbs
                 if (d.get("properties") or {}).get("parentEventhouseItemId") == MON_EH_ID)
print("Bases surveillées :", MON_DBS)

def u(table):
    """Union de la même table sur toutes les bases du hub."""
    return "union isfuzzy=true " + ", ".join(f'database("{d}").{table}' for d in MON_DBS)
```

> 💡 Les nouveaux espaces connectés au hub sont **découverts automatiquement** à chaque exécution : il n'y a rien à modifier dans le notebook quand vous ajoutez un espace.

### Cellule 3 : lecture des exécutions terminées et de l'activité en échec

```python
if not MON_DBS:
    raise RuntimeError("Aucune base de surveillance trouvée : vérifiez MON_EH_NAME et l'étape 2.")

JOBS_SRC = u("ItemJobEventLogs")
ACT_SRC  = u("FabricDataPipelinesActivityRunsLogs")
EXCL     = json.dumps(EXCLUDE_JOBTYPES)
SKIP     = json.dumps(SKIP_SUCCESS_ITEMS)

Q_JOBS = f"""
{JOBS_SRC}
| where Timestamp > ago({LOOKBACK_MIN}m)
| summarize arg_max(Timestamp, *) by JobInstanceId
| where isnotempty(JobEndTime)
| where JobType !in (dynamic({EXCL}))
| where not(JobStatus != "Failed" and ItemName in (dynamic({SKIP})))
| project ItemKind, ItemName, ItemId = tostring(ItemId), WorkspaceName,
          WorkspaceId = tostring(WorkspaceId), CapacityId = tostring(CapacityId),
          JobInstanceId = tostring(JobInstanceId), JobType, InvokeType = JobInvokeType,
          Status = JobStatus,
          ExecutedById = tostring(column_ifexists("ExecutingPrincipalId", "")),
          StartUtc = JobStartTime, EndUtc = JobEndTime,
          DurationSec = round(todouble(datetime_diff("millisecond", JobEndTime, JobStartTime)) / 1000.0, 1)
"""

# Activité « racine » en échec : on ignore les conteneurs (If, ForEach...) qui échouent par propagation
Q_ACT = f"""
{ACT_SRC}
| where Timestamp > ago({LOOKBACK_MIN + 60}m)
| summarize arg_max(Timestamp, *) by PipelineRunId, ActivityName
| where Status == "Failed"
| where ActivityType !in ("IfCondition", "ForEach", "Until", "Switch")
| summarize arg_min(OperationStartTime, ActivityName, ActivityType, FailureType, ErrorCode, ErrorMessage) by PipelineRunId
| project JobInstanceId = tostring(PipelineRunId), ActivityName, ActivityType, FailureType, ErrorCode, ErrorMessage
"""

jobs = kql(MON_URI, MON_DBS[0], Q_JOBS)

try:
    acts = {a["JobInstanceId"]: a for a in kql(MON_URI, MON_DBS[0], Q_ACT)}
except Exception as e:
    print("Journaux d'activités de pipeline indisponibles :", str(e)[:300])
    acts = {}

seen = {r["JobInstanceId"] for r in kql(OPS_URI, OPS_DB,
        "OpsRuns | where DetectedUtc > ago(3d) | distinct JobInstanceId")}
new_jobs = [j for j in jobs if j["JobInstanceId"] not in seen]
print(f"{len(jobs)} exécutions terminées lues, dont {len(new_jobs)} nouvelles")
```

> ℹ️ La jointure entre journaux de jobs et journaux d'activités se fait sur `JobInstanceId` = `PipelineRunId`, après conversion en texte (`tostring`), car `PipelineRunId` est de type guid.
>
> ℹ️ Les colonnes `ActivityInput` / `ActivityOutput` ne sont **jamais** lues : elles peuvent contenir des données sensibles.

### Cellule 4 : enrichissement (message d'erreur, lien) et écriture dans OpsRuns

```python
# Segment d'URL par type d'élément (pour le lien direct)
SEG = {"pipeline": "pipelines", "datapipeline": "pipelines",
       "synapsenotebook": "synapsenotebooks", "notebook": "synapsenotebooks",
       "dataflow": "dataflows-gen2",
       "semanticmodel": "datasets", "dataset": "datasets"}

def item_url(kind, ws, item):
    seg = SEG.get((kind or "").lower().replace(" ", ""))
    if seg is None:   # type inconnu : lien vers l'espace de travail
        return f"https://app.fabric.microsoft.com/groups/{ws}/list?experience=fabric-developer"
    return f"https://app.fabric.microsoft.com/groups/{ws}/{seg}/{item}?experience=fabric-developer"

def job_error(ws, item, job):
    """Message d'erreur exact via l'API Fabric (failureReason)."""
    try:
        r = fab.get(f"v1/workspaces/{ws}/items/{item}/jobs/instances/{job}")
        fr = (r.json() or {}).get("failureReason") or {}
        return fr.get("errorCode"), fr.get("message"), fr.get("isRetriable")
    except Exception as e:
        return "API_ERROR", f"Détail indisponible via l'API : {e}"[:500], None

def sm_error(ws, item):
    """Modèles sémantiques : dernier rafraîchissement (API Power BI)."""
    try:
        v = fabric.PowerBIRestClient().get(
            f"v1.0/myorg/groups/{ws}/datasets/{item}/refreshes?$top=1").json()["value"][0]
        sej = json.loads(v.get("serviceExceptionJson") or "{}")
        return sej.get("errorCode"), sej.get("errorDescription") or json.dumps(sej)[:2000], None
    except Exception as e:
        return "API_ERROR", f"Détail indisponible via l'API : {e}"[:500], None

COLS = ["DetectedUtc", "ItemKind", "ItemName", "ItemId", "WorkspaceName", "WorkspaceId", "CapacityId",
        "JobInstanceId", "JobType", "InvokeType", "Status", "ExecutedById", "StartUtc", "EndUtc", "DurationSec",
        "FailedActivity", "FailedActivityType", "FailureType", "ErrorCode", "ErrorMessage", "IsRetriable", "ItemUrl"]

now = datetime.now(timezone.utc).isoformat()
rows = []
for j in new_jobs:
    r = dict(j, DetectedUtc=now, ItemUrl=item_url(j["ItemKind"], j["WorkspaceId"], j["ItemId"]))
    if (j["Status"] or "").lower() in ("failed", "cancelled"):
        a = acts.get(j["JobInstanceId"], {})
        r.update(FailedActivity=a.get("ActivityName"), FailedActivityType=a.get("ActivityType"),
                 FailureType=a.get("FailureType"))
        kind = (j["ItemKind"] or "").lower()
        code, msg, retri = (sm_error(j["WorkspaceId"], j["ItemId"]) if kind in ("semanticmodel", "dataset")
                            else job_error(j["WorkspaceId"], j["ItemId"], j["JobInstanceId"]))
        r.update(ErrorCode=code or a.get("ErrorCode"), ErrorMessage=msg or a.get("ErrorMessage"),
                 IsRetriable=retri)
    rows.append(r)

def clean(v):
    if v is None: return ""
    if isinstance(v, bool): return "true" if v else "false"
    return str(v).replace("\r", " ").replace("\n", " ")[:4000]

for i in range(0, len(rows), 200):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    for r in rows[i:i + 200]:
        w.writerow([clean(r.get(c)) for c in COLS])
    kql(OPS_URI, OPS_DB, ".ingest inline into table OpsRuns <|\n" + buf.getvalue(), mgmt=True)

failed = sum(1 for r in rows if (r["Status"] or "").lower() == "failed")
print(f"{len(rows)} lignes ingérées dans OpsRuns, dont {failed} échecs")
```

### Cellule 5 : rafraîchissements de modèles sémantiques

Cette cellule réutilise `kql`, `u`, `COLS` et `clean` des cellules 2 à 4. Aucune autre cellule n'est à modifier.

```python
# ---------- Cellule 5 : rafraîchissements de modèles sémantiques ----------
from datetime import timedelta

def to_dt(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None

# 1) Modèles ayant eu un rafraîchissement ou une erreur (tous les espaces du hub)
#    Un échec de rafraîchissement n'a PAS de CommandEnd : on filtre sur CommandBegin et sur Level.
Q_SM = f"""
{u("SemanticModelLogs")}
| where Timestamp > ago({LOOKBACK_MIN}m)
| where (OperationName == "CommandBegin" and EventText has "refresh")
     or Level =~ "Error"
| summarize arg_max(Timestamp, ItemName, WorkspaceName, CapacityId)
    by ItemId = tostring(ItemId), WorkspaceId = tostring(WorkspaceId)
"""
try:
    models = kql(MON_URI, MON_DBS[0], Q_SM)
except Exception as e:
    print("SemanticModelLogs indisponible :", str(e)[:300]); models = []
print(f"{len(models)} modèle(s) avec activité de rafraîchissement")

# 2) Statut et erreur exacts via l'historique des rafraîchissements (API Power BI)
pbi   = fabric.PowerBIRestClient()
since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MIN + 15)
seen_sm = {r["JobInstanceId"] for r in kql(OPS_URI, OPS_DB,
           "OpsRuns | where DetectedUtc > ago(3d) and ItemKind == 'SemanticModel' | distinct JobInstanceId")}

now, sm_rows = datetime.now(timezone.utc).isoformat(), []
for m in models:
    ws, item = m["WorkspaceId"], m["ItemId"]
    try:
        hist = pbi.get(f"v1.0/myorg/groups/{ws}/datasets/{item}/refreshes?$top=50").json().get("value", [])
    except Exception as e:
        print(f"Historique indisponible pour {m['ItemName']} : {str(e)[:200]}"); continue
    for h in hist:
        st, en = to_dt(h.get("startTime")), to_dt(h.get("endTime"))
        rid = str(h.get("requestId") or h.get("id"))
        if (en is None or en < since or rid in seen_sm
                or h.get("status") not in ("Completed", "Failed", "Cancelled")):
            continue   # en cours, trop ancien ou déjà historisé
        r = dict(DetectedUtc=now, ItemKind="SemanticModel", ItemName=m["ItemName"], ItemId=item,
                 WorkspaceName=m["WorkspaceName"], WorkspaceId=ws, CapacityId=m["CapacityId"],
                 JobInstanceId=rid, JobType="Refresh", InvokeType=h.get("refreshType"),
                 Status=h["status"], StartUtc=st.isoformat(), EndUtc=en.isoformat(),
                 DurationSec=round((en - st).total_seconds(), 1),
                 ItemUrl=f"https://app.fabric.microsoft.com/groups/{ws}/datasets/{item}/details?experience=fabric-developer")
        if h["status"] == "Failed":
            sej = json.loads(h.get("serviceExceptionJson") or "{}")
            r.update(FailureType="RefreshFailed", ErrorCode=sej.get("errorCode"),
                     ErrorMessage=sej.get("errorDescription") or json.dumps(sej))
        sm_rows.append(r)

# 3) Écriture dans OpsRuns
for i in range(0, len(sm_rows), 200):
    buf = io.StringIO(); w = csv.writer(buf, lineterminator="\n")
    for r in sm_rows[i:i + 200]:
        w.writerow([clean(r.get(c)) for c in COLS])
    kql(OPS_URI, OPS_DB, ".ingest inline into table OpsRuns <|\n" + buf.getvalue(), mgmt=True)

print(f"{len(sm_rows)} rafraîchissement(s) ingéré(s), dont "
      f"{sum(r['Status'] == 'Failed' for r in sm_rows)} échec(s)")
```

**Comment fonctionne cette cellule**

| Étape | Source | Rôle |
|---|---|---|
| 1. Détection | `SemanticModelLogs` (hub) | Repère les modèles qui ont eu un rafraîchissement ou une erreur pendant la fenêtre `LOOKBACK_MIN` |
| 2. Détail | API Power BI : historique des rafraîchissements | Donne le statut (Completed, Failed, Cancelled), le type de déclenchement et le message exact (`serviceExceptionJson`) |
| 3. Écriture | `OpsRuns` | Une ligne par rafraîchissement terminé, avec `ItemKind = "SemanticModel"` et `JobInstanceId` = identifiant de la requête de rafraîchissement |

> ℹ️ Les lignes `Error` causées par des requêtes de rapport déclenchent seulement une lecture de l'historique. Seuls les rafraîchissements réellement **Failed** dans l'API sont enregistrés comme échecs : ce filtre large n'ajoute pas de fausses alertes.
>
> ℹ️ `$top=50` couvre les rafales de tentatives Direct Lake (environ une toutes les 10 secondes tant qu'une table manque). Sans paramètre, l'API renvoie les 60 dernières entrées.
>
> ℹ️ `FailedActivity` et `IsRetriable` restent vides pour les modèles : ces notions n'existent que pour les pipelines et les jobs.
>
> ℹ️ La fonction `sm_error` de la cellule 4 ne se déclenche jamais, car les modèles ne passent pas par `ItemJobEventLogs`. Vous pouvez la laisser : elle est sans effet.

### Première exécution

1. Gardez `LOOKBACK_MIN = 1440` et cliquez sur **Run all**.
2. La cellule 2 doit afficher la liste des bases (une par espace connecté).
3. La cellule 4 doit afficher par exemple **« 3 lignes ingérées dans OpsRuns, dont 3 échecs »**.
4. La cellule 5 doit afficher **« 1 modèle(s) avec activité de rafraîchissement »**, puis par exemple **« 10 rafraîchissement(s) ingéré(s), dont 10 échec(s) »** (tentatives Direct Lake successives).
5. Relancez les cellules 3 à 5 : vous devez obtenir **« 0 nouvelles »** et **« 0 rafraîchissement(s) ingéré(s) »**. La déduplication fonctionne.

![alt text](Pictures/19.png)
> 📸 **[CAPTURE 21]** *Sortie de la cellule 2 : liste des bases surveillées.*



![alt text](Pictures/20.png)
> 📸 **[CAPTURE 22]** *Sortie de la cellule 4 : lignes ingérées dans OpsRuns.*
> 
![alt text](Pictures/32.png)
> 📸 **[CAPTURE 23]** *Sortie de la cellule 5 : « 1 modèle(s) avec activité de rafraîchissement » et rafraîchissements ingérés.*

Vérifiez dans EH_OpsHub :

```kusto
OpsFailures()
| project StartLocal, EndLocal, WorkspaceName, ItemName, FailedActivity, FailureType,
          ErrorCode, ErrorMessage, IsRetriable, ItemUrl
```
![alt text](Pictures/21.png)
> 📸 **[CAPTURE 24]** *Résultat de OpsFailures() : PL_Test_Fail / FAIL_FileMissing / FILE_MISSING_001 avec le message complet.*

**Résultat attendu pour PL_Test_Fail :**

| Colonne | Valeur attendue |
|---|---|
| FailedActivity | `FAIL_FileMissing` (et non `If_FileMissing`) |
| FailureType | `UserError` |
| ErrorCode | `FILE_MISSING_001` (et non `API_ERROR`) |
| ErrorMessage | *Operation on target FAIL_FileMissing failed: Fichier attendu absent : Files/landing/ventes_AAAAMMJJ.csv \| Pipeline : PL_Test_Fail \| …* |
| IsRetriable | `false` |
| ItemUrl | Ouvre le pipeline quand on clique dessus |

**Résultat attendu pour SM_Test_Fail** (`OpsFailures() | where ItemKind == "SemanticModel"`) :

| Colonne | Valeur attendue |
|---|---|
| ItemKind | `SemanticModel` |
| InvokeType | `OnDemand` (clic sur Refresh now) ou un autre type pour les tentatives automatiques |
| FailureType | `RefreshFailed` |
| ErrorCode | `DirectLake_TableNotFound` |
| ErrorMessage | *We cannot access the source Delta table 'sm_test_lots'…* |
| ItemUrl | Ouvre la page de détails du modèle |

![alt text](Pictures/33.png)
> 📸 **[CAPTURE 25]** *OpsFailures() | where ItemKind == "SemanticModel" : SM_Test_Fail / RefreshFailed / DirectLake_TableNotFound.*

### Planifier le notebook (indispensable)

Tant que le notebook n'est pas planifié, `OpsRuns` ne reçoit aucune nouvelle ligne et **aucune alerte ne part**.

1. Dans la cellule 1, remettez **`LOOKBACK_MIN = 30`**.
2. Dans l'espace, menu **…** de NB_Ops_Enrich → **Schedule** :

| Paramètre | Valeur |
|---|---|
| Scheduled run | On |
| Repeat | **By the minute**, toutes les **5** minutes |
| Start / End | Maintenant / une date lointaine |
| Time zone | Votre fuseau (par exemple UTC-05:00 Eastern Time) |
| Failure notifications | Vous-même ou une équipe : vous êtes prévenu si l'enrichissement échoue |
![alt text](Pictures/22.png)
> 📸 **[CAPTURE 26]** *Fenêtre Schedule de NB_Ops_Enrich : toutes les 5 minutes, avec notifications d'échec.*

> ⚠️ **Identité d'exécution.** Un notebook planifié s'exécute sous l'identité de la personne qui a créé ou modifié la planification en dernier. Ce compte doit avoir au moins le rôle **Viewer** sur **chaque espace source**, sinon `ErrorCode = API_ERROR`. **Pour surveiller les modèles sémantiques, il faut le rôle Contributor** : l'API d'historique des rafraîchissements exige l'autorisation d'écriture sur le modèle. Il doit aussi avoir accès au hub et à EH_OpsHub.
>
> ⚠️ **Expiration.** Une planification expire si son propriétaire ne se connecte pas à Fabric pendant 90 jours consécutifs.

**Vérification :** dans le Monitoring hub, filtrez sur NB_Ops_Enrich. Une exécution **Succeeded** doit apparaître toutes les 5 minutes environ.

---

## 10. Étape 7 : alertes Activator par courriel et Teams

On crée les alertes **à partir d'un KQL Queryset**. Activator réexécute la requête toutes les 5 minutes et envoie **une alerte par ligne retournée**. La requête regroupe les échecs par artefact : **1 artefact en échec = 1 notification par passage**, même en cas de rafale.

### 10.1 Requête d'alerte

Dans EH_OpsHub, ouvrez un Queryset et collez :

```kusto
OpsFailures()
| extend IngestedAt = ingestion_time()       // calculé AVANT le regroupement (lignes non agrégées)
| where IngestedAt > ago(5m)                 // seulement les échecs ajoutés depuis le dernier passage
| summarize arg_max(EndUtc, *), NbEchecs = count() by ItemId   // anti-rafale : 1 ligne par artefact
| project
    Artefact      = ItemName,
    Type          = ItemKind,
    Espace        = WorkspaceName,
    Debut         = strcat(format_datetime(StartLocal, 'yyyy-MM-dd HH:mm:ss'), " (HE)"),
    Erreur        = strcat(format_datetime(EndLocal,   'yyyy-MM-dd HH:mm:ss'), " (HE)"),
    Duree         = strcat(tostring(round(DurationSec, 0)), " s"),
    Activite      = iff(isempty(FailedActivity), "—", FailedActivity),
    TypeActivite  = iff(isempty(FailedActivityType), "—", FailedActivityType),
    TypeEchec     = iff(isempty(FailureType), "—", FailureType),
    Code          = ErrorCode,
    Message       = substring(ErrorMessage, 0, 1500),
    Relancable    = iff(IsRetriable == true, "Oui", "Non"),
    Declenchement = InvokeType,
    Lien          = ItemUrl,
    RunId         = JobInstanceId,
    NbEchecs
```

> ℹ️ **Pourquoi regrouper ?** Un modèle Direct Lake dont la table source manque échoue environ toutes les 10 secondes. Sans regroupement, chaque échec déclencherait sa propre carte Teams et son propre courriel. L'alerte affiche le **dernier** échec de l'artefact (heures, message, lien) et **NbEchecs**, le nombre d'échecs regroupés. Toutes les lignes restent dans `OpsRuns` : le rapport garde l'historique complet.

> 💡 **Testez d'abord avec `ago(1d)`** : vos échecs de test doivent apparaître. Remettez ensuite **`ago(5m)`** avant de créer l'alerte. Il est normal d'obtenir « No rows to show » avec `ago(5m)` quand aucun échec n'est récent.

### 10.2 Règle courriel

Exécutez la requête, puis cliquez sur **Add alert** dans le ruban.

| Section | Valeur |
|---|---|
| Rule name | `ALR_Fabric_Failure_Email` |
| Run query every | **5 minutes** |
| Condition → Check | **On each event** |
| Action | **Email** → To : votre adresse ou une liste de distribution |
| Subject | `🔴 Échec Fabric : @Artefact (@Espace) – @Code` |
| Headline | `@Type @Artefact a échoué` |
| Notes | Modèle ci-dessous |
| Context | Cochez **toutes** les colonnes |
| Save location | Espace **Caldova_Monitoring** → Item : **Create a new item** → `ACT_Fabric_Ops` |

**Modèle Notes :**

```
Début : @Debut | Erreur : @Erreur | Durée : @Duree
Espace : @Espace | Déclenchement : @Declenchement
Activité en échec : @Activite (@TypeActivite) | Type : @TypeEchec
Code : @Code | Relançable : @Relancable
Détail : @Message
Ouvrir l'artefact : @Lien
RunId : @RunId
Échecs regroupés dans l'intervalle : @NbEchecs
```

> ⚠️ **Le piège des champs collés.** Si vous collez ce modèle, les `@Champ` restent du **texte brut** et le message affichera littéralement « @Erreur ». Chaque champ doit devenir une **pastille grise avec un ×**. Tapez **@** puis choisissez le champ dans la liste, ou utilisez le bouton d'étiquette à droite de la zone de texte.
![alt text](Pictures/23.png)
> 📸 **[CAPTURE 27]** *Volet Add rule (courriel) : Subject, Headline et Notes avec des pastilles, et Save location ACT_Fabric_Ops.*

> ⚠️ **N'enregistrez pas la règle dans l'Activator du hub** (`Monitoring_item_Caldova_Monitoring_Activator`). Créez un Activator dédié `ACT_Fabric_Ops`.
>
> ⚠️ **Vérifiez le destinataire.** Un compte d'administration sans boîte courriel ne reçoit rien.

### 10.3 Règle Teams

Dans le volet **Rules** → **Add rule** :

| Section | Valeur |
|---|---|
| Rule name | `ALR_Fabric_Failure_Teams` |
| Run query every / Check | 5 minutes / On each event |
| Action | **Teams** → **Channel post** (recommandé, par exemple dans un canal `Fabric-Alertes`), **Group chat message** ou **Message to individuals** |
| Headline / Notes / Context | Identiques à la règle courriel, **retapés avec @** |
| Save location | Caldova_Monitoring → **ACT_Fabric_Ops** ( ⚠️ existant ; ne pas en créer un nouveau) |
![alt text](Pictures/24.png)
> 📸 **[CAPTURE 28]** *Volet Add rule (Teams) : Headline et Notes avec des pastilles, et Save location ACT_Fabric_Ops.*


> ℹ️ Chaque règle garde **sa propre copie** de la requête. Si vous modifiez la requête, modifiez-la dans les deux règles (Rules → … → Edit).

### 10.4 Résultat
![alt text](Pictures/Notifications.png)
> 📸 **[CAPTURE 29]** *Carte Teams « Fabric Activator » : 🔴 Échec Fabric : PL_Test_Fail (Caldova_Fresh) – FILE_MISSING_001, avec tous les champs et le lien et Courriel d'alerte reçu.*
![alt text](Pictures/34.png)
> 📸 **[CAPTURE 30]** *Alerte pour SM_Test_Fail : une seule notification malgré la rafale, avec « Échecs regroupés dans l'intervalle : 10 ».*



| Information demandée | Champ dans l'alerte |
|---|---|
| Heure de départ | Debut (heure locale) |
| Heure de l'erreur | Erreur (heure locale) |
| Détail de l'erreur | Activite, TypeActivite, TypeEchec, Code, Message |
| Emplacement | Espace, Type |
| Lien direct | Lien (cliquable) |
| Autres | Durée, Déclenchement, Relançable, RunId, NbEchecs (échecs regroupés) |

> ℹ️ Le champ **Activation Time** ajouté par Activator est en **UTC**. C'est pourquoi les heures de la requête portent la mention « (HE) ».
>
> 💡 **Pendant les tests**, arrêtez les règles (interrupteur dans le volet Rules) une fois quelques alertes reçues.

---

## 11. Étape 8 : rapport Power BI des échecs

Tout se fait **dans le portail Fabric**, sans Power BI Desktop.

### 11.1 Créer le rapport depuis le Queryset

1. Ouvrez **EH_OpsHub_queryset** (créé automatiquement avec l'Eventhouse) et vérifiez que la base active est **EH_OpsHub**. Dans un onglet vide, tapez `OpsRunsReport()`, puis cliquez sur **Run**. Cette fonction, créée à l'étape 5 (section 3.4), renvoie toutes les exécutions prêtes pour le rapport.
2. Sélectionnez la requête, puis cliquez sur **Power BI report** dans le ruban.
3. Ajoutez un visuel, puis **File** → **Save this report** → nom **RPT_Fabric_Ops**, espace **Caldova_Monitoring**. Un modèle sémantique est créé en même temps.

> 💡 Passer par la fonction `OpsRunsReport()` plutôt que par une longue requête permet de faire évoluer la logique en KQL sans toucher au modèle sémantique.
![alt text](Pictures/25.png)
> 📸 **[CAPTURE 31]** *Queryset : bouton Power BI report et aperçu du rapport.*

### 11.2 Rendre le lien cliquable

1. Dans Caldova_Monitoring, ouvrez le menu **…** du modèle sémantique → **Open semantic model** → passez en mode **Editing**.
2. Sélectionnez la colonne **ItemUrl** → volet Properties → **Data category : Web URL**.
3. Ajoutez les mesures (**New measure**). Remplacez `'Kusto Query Result'` par le nom de la table dans votre modèle :

```dax
Runs = COUNTROWS('Kusto Query Result')
Failures = CALCULATE([Runs], 'Kusto Query Result'[Status] = "Failed")
Failure rate = DIVIDE([Failures], [Runs])
Failed items = CALCULATE(DISTINCTCOUNT('Kusto Query Result'[ItemId]), 'Kusto Query Result'[Status] = "Failed")
Last failure = CALCULATE(MAX('Kusto Query Result'[EndLocal]), 'Kusto Query Result'[Status] = "Failed")
Item link = SELECTEDVALUE('Kusto Query Result'[ItemUrl])
```

> ⚠️ Les modifications du modèle sont **enregistrées immédiatement**, sans possibilité d'annuler. Si **Open semantic model** est grisé, activez **Users can edit data models in the Power BI service** dans les paramètres de l'espace (Power BI → Général).
![alt text](Pictures/26.png)
> 📸 **[CAPTURE 32]** *Modèle sémantique en mode Editing : ItemUrl avec la catégorie Web URL.*

### 11.3 Construire les pages avec Copilot (facultatif)

Conditions :
- une **capacité payante F2 ou plus** (les capacités d'essai ne sont pas prises en charge) ;
- **Q&A activé** sur le modèle ;
- le rapport en mode **Edit** → icône **Copilot**.

Copilot crée **une page à la fois**. Les prompts sont en anglais pour une meilleure correspondance avec les noms de colonnes.

**Page 1 : vue d'ensemble**
```
Create a report page named "Overview" to monitor Microsoft Fabric job runs and failures.
Add:
- Cards: count of JobInstanceId (total runs), count of JobInstanceId where Status is "Failed" (failures), distinct count of ItemName where Status is "Failed" (failed items), latest EndLocal where Status is "Failed" (last failure).
- A stacked column chart of failures by DateLocal, stacked by ItemKind.
- A bar chart of failures by WorkspaceName.
- A bar chart of the top 10 ErrorCode by number of failures.
- Slicers for DateLocal, WorkspaceName and ItemKind.
- A table of the 10 most recent failures with EndLocal, WorkspaceName, ItemName, ErrorCode and ItemUrl, sorted by EndLocal descending.
```

**Page 2 : détail des erreurs**
```
Create a new report page named "Error details" showing only runs where Status is "Failed".
Add a table with these columns in this order: StartLocal, EndLocal, DurationSec, WorkspaceName, ItemKind, ItemName, FailedActivity, FailedActivityType, FailureType, ErrorCode, ShortMessage, IsRetriable, ItemUrl.
Sort the table by EndLocal descending.
Add slicers for WorkspaceName, ItemKind, ErrorCode and FailureType.
```

**Page 3 : fiche d'échec**
```
Create a new report page named "Failure card" for one failed run.
Add a multi-row card showing ItemName, WorkspaceName, ItemKind, StartLocal, EndLocal, DurationSec, FailedActivity, FailureType, ErrorCode, IsRetriable, InvokeType and JobInstanceId.
Add a table with the full ErrorMessage and ItemUrl.
```

### 11.4 Finitions manuelles (environ 5 minutes)

Copilot ne gère pas la mise en forme. Terminez à la main :

1. **Icône de lien :** dans chaque table, Format → Valeurs → **URL icon : On**.
2. **Extraction (drill-through) :** sur la page « Failure card », ajoutez **JobInstanceId** dans la zone **Drill through**. Ensuite, un clic droit sur une ligne de « Error details » → **Drill through → Failure card**.
3. **Bouton « Ouvrir l'artefact » :** Insérer → Bouton → Action → **Web URL** → **fx** → mesure `[Item link]`.
4. **Formats :** `Failure rate` en pourcentage, `Last failure` en date et heure.
![alt text](Pictures/27.png)
> 📸 **[CAPTURE 33]** *Page du rapport.*


> 💡 **Sans capacité payante**, construisez les trois pages à la main avec la même structure.

---

## 12. Étape 9 : validation de bout en bout

Lancez les quatre artefacts de test, puis cochez :

| # | Vérification | Résultat attendu |
|---|---|---|
| 1 | Paramètres du hub | Status **Enabled**, Diagnostic data collection |
| 2 | `ItemJobEventLogs` | Les exécutions apparaissent en environ 5 minutes |
| 3 | NB_Ops_Enrich | Une exécution **Succeeded** toutes les 5 minutes (Monitoring hub) |
| 4 | `OpsFailures()` | Une ligne par échec, avec code et message exacts |
| 5 | Pipeline | `FAIL_FileMissing` / `FILE_MISSING_001` / IsRetriable = false |
| 6 | Notebook | Échec planifié avec `FileNotFoundError` et `FILE_MISSING_002` dans le message |
| 7 | Dataflow Gen2 | `DATE_INVALID_001` avec la liste des lots L-003, L-004 |
| 8 | Modèle sémantique | `SM_Test_Fail` / `RefreshFailed` / `DirectLake_TableNotFound`, lien vers la page de détails du modèle |
| 9 | Teams | Une carte par artefact en échec, en 5 à 15 minutes |
| 10 | Courriel | Un message par artefact en échec |
| 11 | Anti-rafale | Les 10 échecs Direct Lake de SM_Test_Fail produisent **une seule** alerte, avec NbEchecs = 10 (ou réparties sur deux passages au plus) |
| 12 | Liens | Chaque lien ouvre l'artefact en erreur |
| 13 | Rapport | Les échecs apparaissent avec un lien cliquable, y compris le type `SemanticModel` |
| 14 | Nouvel espace | Après l'étape 2 sur un nouvel espace, ses échecs arrivent **sans modifier** le notebook, les alertes ni le rapport |

![alt text](Pictures/35.png)
> 📸 **[CAPTURE 34]** *Rapport Power BI : échecs des quatre types de test, dont SemanticModel, avec liens cliquables.*

---

## 13. Bonus : le diagnostic assisté par IA (Investigate)

Avec l'option **AI powered investigations** cochée (étapes 1 et 2), le **Monitoring hub** propose un bouton **Investigate** sur les exécutions en échec. L'agent d'opérations analyse l'exécution et produit un rapport de diagnostic.

Lors de nos tests sur PL_Test_Fail, le diagnostic a correctement identifié :
- le fichier manquant ;
- l'activité `FAIL_FileMissing` ;
- le code `FILE_MISSING_001`.


![alt text](Pictures/28.png)
> 📸 **[CAPTURE 35]** *Rapport de diagnostic produit par Investigate.*

C'est un bon complément aux alertes : l'alerte prévient, Investigate aide à comprendre.

---

## 14. Dépannage : les pièges rencontrés

| Symptôme | Cause | Solution |
|---|---|---|
| Tables vides, hub en **Status : Disabled**, notification « Unable to update diagnostic data collection » | Paramètre du locataire **Allow monitoring data collection** désactivé | L'activer (étape 0), puis réactiver la collecte dans le hub |
| Le bouton **Open** du Monitoring item ne fait rien | Comportement normal | Workspace settings → Monitoring → Manage settings |
| Pas de bouton **Investigate** | AI powered investigations décoché dans l'espace source | Le cocher dans Workspace settings → Monitoring |
| Les exécutions antérieures n'apparaissent pas | Pas de reprise de l'historique | Normal : seules les exécutions postérieures à l'activation sont collectées |
| Notebook en **Stopped** au lieu de Failed | Exécution interactive (`RunNotebookInteractive`) | Le déclencher par planification ou par pipeline |
| Erreur d'expression « activity not found » | Nom d'activité avec une casse différente | Respecter exactement la casse (`GM_CheckFile`) |
| Le message affiche un GUID au lieu du nom du pipeline | `pipeline().Pipeline` utilisé | Utiliser `pipeline().PipelineName` |
| `ErrorMessage` vide dans les journaux d'activités | Comportement des activités Fail | Le notebook lit le message via l'API Fabric (`failureReason`) |
| `ErrorCode = API_ERROR` dans OpsRuns | L'identité du notebook n'a pas accès à l'espace source | Lui donner au moins le rôle Viewer sur l'espace |
| Aucune nouvelle ligne dans OpsRuns | Notebook non planifié ou `LOOKBACK_MIN` trop court | Planifier toutes les 5 minutes, `LOOKBACK_MIN = 30` |
| OpsRuns rempli de succès de NB_Ops_Enrich | Le hub se surveille lui-même | `SKIP_SUCCESS_ITEMS = ["NB_Ops_Enrich"]` |
| L'alerte affiche « @Erreur » en toutes lettres | Champ collé au lieu d'être inséré | Retaper **@** et choisir le champ (pastille) |
| « Relançable : 0 » | Booléen affiché comme un chiffre | `iff(IsRetriable == true, "Oui", "Non")` |
| Confusion sur les heures | Activation Time est en UTC | Heures locales libellées « (HE) » dans la requête |
| Modification d'alerte non prise en compte | Chaque règle a sa propre copie de la requête | Modifier les deux règles |
| Impossible de définir la destination du dataflow | La requête est en erreur | Procéder en deux temps (succès, puis échec) |
| Bouton Copilot absent dans Power BI | Capacité d'essai ou Q&A désactivé | Capacité F2 ou plus et Q&A activé, ou construction manuelle |
| Échec de modèle sémantique absent d'OpsRuns | Les modèles ne figurent pas dans `ItemJobEventLogs` | Ajouter la cellule 5 du notebook |
| Cellule 5 : « 0 modèle » malgré un échec | Filtre sur `CommandEnd` seul (absent en cas d'échec) ou rafraîchissement hors de la fenêtre `LOOKBACK_MIN` | Garder le filtre `CommandBegin` + `Level =~ "Error"` ; vérifier `LOOKBACK_MIN` |
| Cellule 5 : « Historique indisponible », erreur 401 ou 403 | L'API d'historique exige l'autorisation d'écriture sur le modèle | Donner le rôle **Contributor** à l'identité du notebook sur l'espace source |
| Plusieurs alertes pour le même modèle | Direct Lake réessaie environ toutes les 10 secondes tant que la table manque | Requête d'alerte anti-rafale (section 10.1), dans **les deux** règles |
| Plus aucune exécution planifiée | Planification expirée (90 jours sans connexion du propriétaire) | Utiliser un compte de service ; voir la section 15 |

---

## 15. Limites et passage en production

| Sujet | Recommandation |
|---|---|
| **Ingestion** | `.ingest inline` convient aux faibles volumes (démo, quelques dizaines d'échecs par passage). Pour de gros volumes, préférez l'ingestion en file d'attente (queued ingestion) ou passez par un Eventstream ou une table de lakehouse. |
| **Identité** | Ne rattachez pas la planification à un compte personnel. Utilisez une **identité d'espace de travail** ou un **principal de service**. |
| **Coût** | Une requête toutes les 5 minutes maintient l'Eventhouse **toujours actif**. Ajustez la fréquence (10 à 15 minutes) selon l'urgence réelle. |
| **Modèles sémantiques** | Validé avec un modèle Direct Lake dont la table source a été renommée. La détection dépend de `SemanticModelLogs`, et la cellule 5 lit au plus les 50 derniers rafraîchissements par modèle à chaque passage. L'identité du notebook doit avoir le rôle **Contributor** sur les espaces sources. |
| **Région** | Gardez le hub et les espaces sources dans la même région. |
| **Custom endpoint** | Il ne peut être activé qu'à la création du hub (préversion). |
| **Préversions** | Certaines fonctionnalités sont en préversion : l'interface et les comportements peuvent évoluer. |
| **Confidentialité** | N'exposez pas `ActivityInput` / `ActivityOutput` dans les alertes ni dans le rapport. |

---

## 16. Pour aller plus loin

- **Synthèse quotidienne à 7 h :** un notebook et un pipeline planifiés qui envoient chaque matin, par courriel et Teams, le bilan des exécutions et des échecs des dernières 24 heures.
- **Règles avancées dans un Operations agent :** par exemple, 3 échecs ou plus en 24 heures pour un même artefact, une durée supérieure au double de la médiane, une rafale d'échecs dans un espace, ou aucun succès depuis 26 heures.
- **Relance automatique** uniquement si `IsRetriable = true` ou si `FailureType = SystemError`, avec l'action « Run Fabric activities » d'Activator.
- **Étendre la couverture :** connectez d'autres espaces (étape 2). Le notebook, les alertes et le rapport les prennent en compte automatiquement.

---

## 17. Glossaire

| Terme | Définition |
|---|---|
| **Workspace monitoring** (surveillance de l'espace de travail) | Fonctionnalité de Fabric qui collecte les journaux d'exécution d'un espace dans une base KQL. |
| **Monitoring item** (élément de surveillance, hub) | Élément qui centralise la surveillance d'un ou plusieurs espaces. Il comprend un Eventhouse, un EventStream, un Activator et un Operations agent. |
| **Eventhouse** | Moteur d'analyse en temps réel de Fabric qui contient des bases KQL. |
| **Base KQL** | Base de données interrogée en Kusto Query Language (KQL). |
| **KQL Queryset** | Éditeur de requêtes KQL enregistrées. Les alertes Activator peuvent y être créées. |
| **Activator** | Service de Fabric qui déclenche des actions (courriel, Teams, exécution d'un élément) quand une condition est remplie. |
| **Operations agent / Investigate** | Agent d'IA qui diagnostique une exécution en échec depuis le Monitoring hub. |
| **ItemJobEventLogs** | Table des événements de jobs (pipelines, notebooks, dataflows…) de la surveillance. |
| **FabricDataPipelinesActivityRunsLogs** | Table des exécutions d'activités de pipeline. |
| **JobInstanceId** | Identifiant unique d'une exécution. Pour un pipeline, il est égal au `PipelineRunId`. |
| **failureReason** | Objet de l'API Fabric qui contient le code, le message et le caractère relançable de l'erreur. |
| **SemanticModelLogs** | Table de la surveillance qui journalise les opérations du moteur des modèles sémantiques (requêtes, rafraîchissements, erreurs). |
| **Direct Lake** | Mode de stockage d'un modèle sémantique qui lit directement les tables Delta de OneLake, sans importer les données. |
| **Historique des rafraîchissements** (refresh history) | Liste des rafraîchissements d'un modèle, exposée par l'API Power BI. Le champ `serviceExceptionJson` y contient le code et le message d'erreur. |
| **Dataflow Gen2** | Outil de transformation de données Power Query dans Fabric. |
| **Job Scheduler** | Planificateur intégré de Fabric (minute, heure, jour, semaine, mois). |
| **Extraction (drill-through)** | Navigation Power BI d'une ligne vers une page de détail filtrée. |

---

## 18. Références

- Activer la surveillance de l'espace de travail : https://learn.microsoft.com/en-us/fabric/fundamentals/enable-workspace-monitoring
- Créer des alertes Activator à partir d'un KQL Queryset : https://learn.microsoft.com/en-us/fabric/real-time-intelligence/data-activator/activator-alert-queryset
- Job Scheduler dans Microsoft Fabric : https://learn.microsoft.com/en-us/fabric/fundamentals/job-scheduler
- Utiliser les notebooks (contexte de sécurité d'exécution) : https://learn.microsoft.com/en-us/fabric/data-engineering/how-to-use-notebook
- Exécuter, planifier ou déclencher un pipeline : https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-runs
- Créer un rapport Power BI à partir d'un KQL Queryset : https://learn.microsoft.com/en-us/fabric/real-time-intelligence/create-powerbi-report
- Connecter une base KQL à Power BI Desktop : https://learn.microsoft.com/en-us/fabric/real-time-intelligence/power-bi-data-connector
- Modifier des modèles sémantiques dans le service Power BI : https://learn.microsoft.com/en-us/power-bi/transform-model/service-edit-data-models
- Créer et modifier des rapports Power BI avec Copilot : https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-create-reports
- Vue d'ensemble de Copilot pour Power BI (prérequis de capacité) : https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-introduction
- Journaux d'opérations des modèles sémantiques (SemanticModelLogs) : https://learn.microsoft.com/en-us/fabric/enterprise/powerbi/semantic-model-operations
- API Power BI : historique des rafraîchissements d'un modèle (Get Refresh History In Group) : https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/get-refresh-history-in-group

---

*Ce guide a été testé dans un espace de démonstration en décembre 2026. Certaines fonctionnalités sont en préversion et peuvent évoluer. Vos retours sont les bienvenus en commentaire.*

#MicrosoftFabric #PowerBI #DataEngineering #RealTimeIntelligence #Activator #DataOps #Observabilite
