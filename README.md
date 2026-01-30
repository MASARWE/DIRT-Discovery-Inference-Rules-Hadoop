# DIRT – Discovery of Inference Rules with Hadoop

Implementation of the DIRT (Discovery of Inference Rules from Text) algorithm using Hadoop MapReduce on AWS EMR. This system measures similarity between dependency paths/sentences using the biarcs dataset.

## Overview

The DIRT algorithm is implemented as a pipeline of 7 MapReduce jobs that:
1. Compute statistics needed for Mutual Information (MI) calculation
2. Calculate MI values for path-slot-word combinations
3. Build path representations with their filler words
4. Compute similarity between pairs of paths from a test set

## System Architecture

### Components

- **Runner** (local): Creates EMR cluster, submits jobs, manages AWS resources
- **StepRunner** (on EMR): Defines and executes the 7-step MapReduce pipeline
- **Steps 1-7**: Individual MapReduce jobs for statistical computation and similarity measurement

### Pipeline Steps

1. **Step 1**: Filter invalid biarcs and compute `|*,slot,*|` counts
2. **Step 2**: Compute `|p,slot,*|` counts
3. **Step 3**: Compute `|*,slot,w|` counts
4. **Step 4**: Calculate Mutual Information MI(p,slot,w)
5. **Step 5**: Group paths with their filler words and MI values
6. **Step 6**: Merge path representations with test set pairs
7. **Step 7**: Compute similarity between path pairs and generate final output

## EMR Configuration

- **Region**: us-east-1
- **Release**: emr-5.0.0
- **Hadoop Version**: 2.7.2
- **Master Instance**: m4.xlarge
- **Core Instance**: m4.xlarge
- **Instance Count**: 8
- **Service Role**: EMR_DefaultRole
- **EC2 Job Role**: EMR_EC2_DefaultRole

## Input/Output

### Inputs
- **Biarcs Dataset**: Dependency path data from S3
  - Small input: 10 files
  - Big input: 99 files
- **Test Set**: 
  - `positive-preds.txt` and `negative-preds.txt`
  - Format: `path0 \t path1`

### Outputs
- **Final Output**: `s3://dirt-bucket-2026/output/DIRT_Step7_Output/`
- **Logs**: `s3://dirt-bucket-2026/logs/`
- **Intermediate Steps**: `s3://dirt-bucket-2026/output/`

## Project Structure

```
.
├── pom.xml                    # Maven configuration
├── src/
│   └── main/
│       └── java/
│           ├── Runner.java        # AWS EMR cluster manager
│           ├── StepRunner.java    # Pipeline orchestrator
│           ├── Stemmer.java       # Text stemming utility
│           ├── Step1.java         # Filter & count |*,slot,*|
│           ├── Step2.java         # Compute |p,slot,*|
│           ├── Step3.java         # Compute |*,slot,w|
│           ├── Step4.java         # Calculate MI values
│           ├── Step5.java         # Group paths with fillers
│           ├── Step6.java         # Merge with test set
│           └── Step7.java         # Similarity computation
├── Reports/
│   ├── Design.txt             # Detailed system design
│   └── Analysis.pdf           # Performance analysis
├── uris.txt                   # Input file URIs (99 files)
└── uris_0_29.txt             # Input file URIs (10 files)
```

## Building the Project

```bash
mvn clean compile package
```

This generates: `target/my-aws-app-1.0-SNAPSHOT.jar`

## Running Locally (Test)

```bash
mvn clean compile exec:java \
  -Dexec.mainClass="Runner" \
  -Dexec.args="Positive NA NA $INPUTS"
```

## Running on AWS EMR

1. **Upload JAR to S3**:
   ```bash
   aws s3 cp target/my-aws-app-1.0-SNAPSHOT.jar s3://dirt-bucket-2026/
   ```

2. **Configure AWS credentials** in `Runner.java` or environment

3. **Execute Runner**:
   ```bash
   java -cp target/my-aws-app-1.0-SNAPSHOT.jar Runner <test-set> <inputs...>
   ```
   - `<test-set>`: "Positive" or "Negative"
   - `<inputs...>`: S3 paths to biarcs files

## Performance Statistics

### Small Input (10 files)
- **Input Records**: ~176M biarcs
- **Final Output**: 7 similarity scores
- **Total Processing Time**: ~45 minutes
- **Memory Usage**: Peak ~34 GiB

### Big Input (99 files)
- **Input Records**: ~1.78B biarcs
- **Final Output**: 490 similarity scores
- **Total Processing Time**: ~6 hours
- **Memory Usage**: Peak ~236 GiB

## Algorithm Details

The DIRT algorithm uses Mutual Information (MI) to measure the association between dependency paths and their slot fillers:

```
MI(p,slot,w) = log( (|p,slot,w| * |*,*,*|) / (|p,slot,*| * |*,slot,w|) )
```

Path similarity is computed using Lin's measure based on the intersection of filler words and their MI values.

## Requirements

- Java 8+
- Maven 3.6+
- AWS Account with EMR access
- S3 bucket for input/output storage

## AWS Permissions Required

- `elasticmapreduce:*`
- `s3:GetObject`, `s3:PutObject`
- `ec2:*` (for cluster instances)
- IAM roles: `EMR_DefaultRole`, `EMR_EC2_DefaultRole`

## License

Academic project - Ben-Gurion University of the Negev

## Authors

Zaki Masarwe

## References

- Lin, D., & Pantel, P. (2001). DIRT – Discovery of Inference Rules from Text. ACM SIGKDD.
- Hadoop MapReduce Documentation: https://hadoop.apache.org/
