# Smart Energy — Analyse du Réseau Électrique (Données Réelles RTE éCO2mix)

Plateforme Big Data (Architecture Lambda) exploitant des **données réelles officielles** issues de l'API publique **RTE / OpenData Réseaux Énergies (`éCO2mix régional temps réel`)** :
- **Source officielle :** https://odre.opendatasoft.com/explore/dataset/eco2mix-regional-tr/
- **Jeu de données :** `data/eco2mix_reel.txt` (1 000 relevés réels du 10/12/2026 sur les 12 régions de France).
- **Format (6 colonnes séparées par tabulation) :** `date`, `heure`, `region`, `conso_mw`, `renouvelable_mw`, `statut` (`PIC` si `>= 5 500 MW`, sinon `NORMAL`).

---

## 1. Structure du projet

```text
Projet_BigData_SmartEnergy/
├── Presentation_SmartEnergy_BigData.pptx   # Présentation PowerPoint (11 slides)
├── README.md                               # Guide d'exécution et préparation soutenance
├── data/
│   └── eco2mix_reel.txt                    # 1 000 relevés réels RTE éCO2mix
├── 1-kafka-producer/
│   ├── MeterProducer.java                  # Producteur Kafka -> envoie vers 'energie-topic'
│   └── EnergyArchiver.java                 # Consommateur Kafka -> archive vers HDFS
├── 2-spark-batch/
│   ├── pom.xml
│   └── src/main/java/smartenergy/batch/EnergyBatchApp.java
├── 3-spark-streaming/
│   ├── pom.xml
│   └── src/main/java/smartenergy/streaming/EnergyStreamingApp.java
├── 4-hbase-storage/
│   ├── pom.xml
│   └── src/main/java/smartenergy/hbase/HBaseEnergyLoader.java
├── 5-dashboard/
│   └── index.html                          # Tableau de bord interactif (Google Chrome)
└── scripts/
    └── run_demo.sh                         # Script récapitulatif
```

---

## 2. Exécution pas à pas

### Étape 0 — Démarrer le cluster Docker (PowerShell)
```powershell
docker start hadoop-master hadoop-worker1 hadoop-worker2
docker ps
```

### Étape 1 — Copier le projet dans `hadoop-master`
```powershell
docker cp "$env:USERPROFILE\OneDrive\Desktop\Projet_BigData_SmartEnergy" hadoop-master:/root/smartenergy
docker exec -it hadoop-master bash
```

### Étape 2 — Démarrer les services
```bash
./start-hadoop.sh
./start-kafka-zookeeper.sh
start-hbase.sh
jps
```

### Étape 3 — Charger les données réelles dans HDFS
```bash
hdfs dfs -mkdir -p /user/root/smartenergy/input
hdfs dfs -put -f /root/smartenergy/data/eco2mix_reel.txt /user/root/smartenergy/input/
hdfs dfs -ls /user/root/smartenergy/input
```

### Étape 4 — Compiler et exécuter Spark Batch sur YARN
*(Si Maven n'est pas encore installé : `apt update && apt install -y maven`)*
```bash
cd /root/smartenergy/2-spark-batch
mvn clean package
hdfs dfs -rm -r -f /user/root/smartenergy/output-batch
spark-submit --class smartenergy.batch.EnergyBatchApp \
  --master yarn --deploy-mode client \
  target/energy-batch-1.0.jar \
  /user/root/smartenergy/input/eco2mix_reel.txt \
  /user/root/smartenergy/output-batch
```
> Interfaces web dans **Google Chrome** : `http://localhost:8088` (YARN) et `http://localhost:9870` (HDFS).

### Étape 5 — Stocker et vérifier dans HBase
```bash
cd /root/smartenergy/4-hbase-storage
mvn clean package
java -cp "target/energy-hbase-1.0.jar:lib/*" smartenergy.hbase.HBaseEnergyLoader
```
Vérification dans `hbase shell` :
```bash
hbase shell
scan 'energie_stats'
get 'energie_stats', 'reg_IDF'
exit
```

### Étape 6 — Flux temps réel : Kafka + Spark Streaming
1. **Créer le topic Kafka :**
```bash
kafka-topics.sh --create --if-not-exists --topic energie-topic \
  --replication-factor 1 --partitions 3 --bootstrap-server localhost:9092
```
2. **Compiler le streaming Spark :**
```bash
cd /root/smartenergy/3-spark-streaming
mvn clean compile assembly:single
```
3. **Terminal 1 (Spark Streaming) :**
```bash
spark-submit --class smartenergy.streaming.EnergyStreamingApp \
  --master local[2] \
  /root/smartenergy/3-spark-streaming/target/energy-streaming-1.0-jar-with-dependencies.jar \
  localhost:9092 energie-topic
```
4. **Terminal 2 (Producteur Kafka) :**
```bash
cd /root/smartenergy/1-kafka-producer
javac -cp "$KAFKA_HOME/libs/*" MeterProducer.java
java -cp "$KAFKA_HOME/libs/*":. MeterProducer energie-topic /root/smartenergy/data/eco2mix_reel.txt
```

### Étape 7 — Tableau de bord
Double-cliquez sur `5-dashboard/index.html` pour l'ouvrir dans **Google Chrome**.

---

## 3. Questions probables en soutenance & Réponses simples

1. **D'où viennent vos données ?**  
   *Réponse :* Ce sont des **données réelles officielles** téléchargées depuis l'API publique **RTE / OpenData Réseaux Énergies (`éCO2mix régional temps réel`)** sur `odre.opendatasoft.com`. Le fichier contient 1 000 relevés réels du 10/12/2026 couvrant les 12 régions françaises (consommation en MW et production renouvelable éolien + solaire + hydraulique).

2. **Comment avez-vous défini les pics de charge ?**  
   *Réponse :* Tout relevé régional supérieur ou égal à `5 500 MW` est marqué `PIC`. Spark Streaming compte ces pics en temps réel toutes les 5 secondes et trie les régions les plus chargées en premier.

3. **Pourquoi utiliser la région comme clé dans `MeterProducer` (Kafka) ?**  
   *Réponse :* Dans Kafka, deux messages ayant la même clé vont dans la même partition, ce qui préserve l'ordre chronologique des relevés pour chaque région.

4. **Pourquoi `.cache()` dans `EnergyBatchApp` ?**  
   *Réponse :* On calcule 3 indicateurs sur le même RDD (`conso_moyenne`, `renouvelable`, `pics`). `.cache()` garde le RDD en mémoire pour ne lire HDFS qu'une seule fois.
