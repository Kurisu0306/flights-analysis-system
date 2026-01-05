# Docker Deployment

This folder contains the Docker configuration to package the Flights Analysis System into a single container.

## Prerequisites

- Docker installed on your machine.
- At least 6GB of RAM allocated to Docker (if running on Desktop/Mac/Windows).

## How to Build

Run the following command from the project root:

```bash
docker build -t flights-analysis-system -f docker/Dockerfile .
```

Note: The build process downloads Hadoop, HBase, Spark, Kafka, and builds the Java project. It may take 10-20 minutes depending on your internet connection.

## How to Run

Run the container mapping the necessary ports:

```bash
docker run -d \
  --name flights-system \
  -p 5000:5000 \
  -p 9870:9870 \
  -p 8088:8088 \
  -p 16010:16010 \
  -p 8080:8080 \
  flights-analysis-system
```

### Access Points

- **Web Application**: http://localhost:5000
- **HDFS NameNode**: http://localhost:9870
- **YARN ResourceManager**: http://localhost:8088
- **HBase Master**: http://localhost:16010
- **Spark Master**: http://localhost:8080

## Data Initialization

On the first run, the container will:
1. Initialize MySQL database.
2. Format HDFS Namenode.
3. Start all services.
4. Upload `data/flights_2007.csv` to HDFS (if it exists in the image).

### Running Offline Analysis

Open the Web App (http://localhost:5000), and use the "Compute" / "Manual Calculation" button to trigger offline Spark jobs.
Or manually inside container:

```bash
docker exec -it flights-system bash
cd /app/scripts
# Create/Run your offline script
```

## Troubleshooting

To see logs:

```bash
docker logs -f flights-system
```

To enter the container:

```bash
docker exec -it flights-system bash
```

