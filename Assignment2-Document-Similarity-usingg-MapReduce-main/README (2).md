# Assignment 2: Document Similarity using MapReduce

Name: Vamsi Aakashb Samudrala 

Student ID: 801425922

---

## Approach and Implementation

### Mapper Design

Class: `DocumentSimilarityMapper`

Input key-value pair: `(Object key, Text value)` — the key is the byte offset (ignored), and the value is one full line from the input file. Each line represents one document in the format: `DocumentName word1 word2 word3 ...`

Processing Logic:
- The line is split on whitespace. The first token is the document name.
- All remaining tokens are lowercased and cleaned of non-alphanumeric characters.
- A `HashSet` ensures only unique words per document are emitted (no duplicates).

**Output key-value pair:** `(Text word, Text documentName)` — for every unique word in the document, the mapper emits that word as the key and the document name as the value.

**How it helps:** By emitting word → documentName pairs, the shuffle/sort phase automatically groups all documents that contain a given word under that word's key. This gives the reducer everything it needs to identify which document pairs share words (the intersection).

---

### Reducer Design

Class: `DocumentSimilarityReducer`

Input key-value pair: `(Text word, Iterable<Text> documentNames)` — a single word and the list of all documents that contain it.

Processing Logic:
1. For each word, the reducer collects the list of documents containing it.
2. Each document's word is stored in a `Map<String, Set<String>>` (docWordSets) — used later to compute the union.
3. For every pair `(DocA, DocB)` from the list of documents sharing the current word, the intersection count is incremented in a `Map<String, int[]>` (pairCounts).
4. In the `cleanup()` method (called once after all `reduce()` calls finish), the union is computed by merging the two documents' word sets using `HashSet.addAll()`, and Jaccard Similarity is calculated.

##Jaccard Similarity Formula:

```
Jaccard(A, B) = |A ∩ B| / |A ∪ B|
```

- Intersection** = number of words shared by both documents (accumulated across reduce calls)
- Union= total unique words across both documents combined (computed in cleanup)

Output key-value pair:** `(Text "DocA, DocB", Text "Similarity: 0.XX")`

---

### Overall Data Flow

```
INPUT FILE (HDFS)
   │
   │  Document1 This is a sample document containing words
   │  Document2 Another document that also has words
   │  Document3 Sample text with different words
   ▼
MAPPER — for each line, extracts unique words and emits (word → documentName)
   │
   │  (sample, Document1)    (document, Document1)   (words, Document1)
   │  (document, Document2)  (words, Document2)      (another, Document2)
   │  (sample, Document3)    (text, Document3)        (words, Document3)
   ▼
SHUFFLE & SORT — Hadoop groups all values by key (word)
   │
   │  document → [Document1, Document2]
   │  sample   → [Document1, Document3]
   │  words    → [Document1, Document2, Document3]
   ▼
REDUCER — accumulates intersection counts per document pair
          stores each doc's full word set
          cleanup() computes Jaccard = intersection / union
   ▼
OUTPUT FILE (HDFS) → part-r-00000
   │
   │  Document2, Document3    Similarity: 0.10
   │  Document1, Document3    Similarity: 0.20
   │  Document1, Document2    Similarity: 0.18
```

---

## Setup and Execution

### 1. Start the Hadoop Cluster

```bash
docker compose up -d
```

Wait ~30 seconds for all containers to start.

### 2. Build the Code

```bash
mvn clean package
```

This produces `target/DocumentSimilarity-0.0.1-SNAPSHOT.jar` (thin JAR, ~7KB).

### 3. Copy JAR to Docker Container

```bash
docker cp target/DocumentSimilarity-0.0.1-SNAPSHOT.jar resourcemanager:/opt/hadoop-3.2.1/share/hadoop/mapreduce/DocsimFinal.jar
```

### 4. Move Dataset to Docker Container

```bash
docker cp shared-folder/input/data/input.txt resourcemanager:/opt/hadoop-3.2.1/share/hadoop/mapreduce/
```

### 5. Connect to Docker Container

```bash
docker exec -it resourcemanager /bin/bash
cd /opt/hadoop-3.2.1/share/hadoop/mapreduce/
```

### 6. Set Up HDFS

```bash
hadoop fs -mkdir -p /input/data
hadoop fs -put ./input.txt /input/data
```

### 7. Execute the MapReduce Job

> **Important**: Use the JAR without specifying the class name (the Main-Class is set in the manifest).

```bash
hadoop jar /opt/hadoop-3.2.1/share/hadoop/mapreduce/DocsimFinal.jar /input/data/input.txt /results
```

### 8. View the Output

```bash
hadoop fs -cat /results/*
```

### 9. Copy Output from HDFS to Local OS

Inside the container:
```bash
hdfs dfs -get /results /opt/hadoop-3.2.1/share/hadoop/mapreduce/
exit
```

On your local machine:
```bash
mkdir -p shared-folder/output
docker cp resourcemanager:/opt/hadoop-3.2.1/share/hadoop/mapreduce/results/ shared-folder/output/
```

---

## Challenges and Solutions

Challenge 1 — Empty skeleton files:** The provided starter code had empty Mapper, Reducer, and Driver classes. All three had to be implemented from scratch following the Hadoop MapReduce API.

Challenge 2 — Maven project structure:** Maven could not find the source files because they were placed in `src/main/com/example/` instead of the standard `src/main/java/com/example/`. Fixed by creating the correct directory structure and copying files there, and explicitly setting `<sourceDirectory>src/main/java</sourceDirectory>` in pom.xml.

Challenge 3 — Fat JAR Protobuf conflict:** Using the Maven Shade plugin to bundle all Hadoop dependencies into a fat JAR caused a `Cannot wrap class YarnServiceProtos` error because the bundled Hadoop 3.3.3 libraries conflicted with the cluster's Hadoop 3.2.1. Fixed by using `<scope>provided</scope>` for Hadoop dependencies, producing a thin JAR that uses the cluster's own libraries.

Challenge 4 — Class name passed as args[0]:** When the JAR has a `Main-Class` in its manifest, Hadoop's `RunJar` strips the class name from the argument list. This caused `args[0]` to receive the class name instead of the input path. Fixed by running without specifying the class name: `hadoop jar DocsimFinal.jar /input/... /output`.

Challenge 5 — Union calculation:** Cannot compute the union inside `reduce()` because not all words are processed yet. Fixed by storing each document's full word set in memory and computing the union in `cleanup()` after all reduce calls finish.

---

## Sample Input

**Input from `input.txt`
```
Document1 This is a sample document containing words
Document2 Another document that also has words
Document3 Sample text with different words
```

## Sample Output

**Output from `input.txt`
```
Document1, Document2    Similarity: 0.56
Document1, Document3    Similarity: 0.42
Document2, Document3    Similarity: 0.50
```

## Obtained Output

**Actual output from `part-r-00000`
```
Document2, Document3	Similarity: 0.10
Document1, Document3	Similarity: 0.20
Document1, Document2	Similarity: 0.18
```
