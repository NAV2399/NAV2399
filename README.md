Hi, I'm Naveen 👋

Aspiring Data Engineer · Georgian College · building streaming pipelines and figuring out what breaks them.

I like taking a messy problem, digging until I understand why it's happening, and turning that into something that runs reliably. Most of my time outside class goes into coding real projects end to end: ingest, process, store, monitor, and prove it works.

🔍 What I'm into
Streaming pipelines: Kafka, Flink, event time, watermarks, and getting real-time data right
Data engineering: medallion architectures, Delta Lake, PySpark, data quality and reconciliation
Generative AI for data: exploring where LLMs fit into pipelines, monitoring and data tooling
Solving hard problems: debugging failures, reading the error properly, and fixing the cause, not the symptom
🚀 Featured project
Drift Monitor: real-time data drift detection

Replays 6.36M payment transactions through Kafka and detects drift both live and offline.

Live path: Redpanda (Kafka) → Apache Flink SQL with 6-hour event-time windows → email alerts via Gmail
Batch path: idempotent S3 sink → Bronze/Silver/Gold medallion in Databricks (Delta), reconciled to the row
Detectors: PSI, KS and ADWIN, scored against a no-drift control
Results: false alarms cut from 25% to ~4% by calibration; injected drift caught in the first affected window; 8/8 alerts delivered in the live run
Engineering: pytest + GitHub Actions CI, Docker Compose, least-privilege AWS, $0 cloud spend
🛠️ Tech stack

Languages: Python · SQL
Streaming: Apache Kafka (Redpanda) · Apache Flink
Processing & storage: PySpark · Databricks · Delta Lake · AWS S3 · DuckDB · Parquet
Tooling: Docker · Git · GitHub Actions · pytest · Linux (WSL)

🌱 Currently learning
Orchestration with Airflow
Exactly-once streaming and deduplication
GenAI and LLM applications on top of data pipelines
🤝 Let's connect

Open to Data Engineering roles and conversations about streaming, data quality and GenAI.

LinkedIn · GitHub
