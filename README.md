\# Apache Beam Distributed Processing Benchmark Project



This project was developed for the Distributed Software Engineering course.



The project demonstrates a distributed-ready Apache Beam processing environment executed inside Docker containers using Apache Beam and Python.



\## Features



\- Apache Beam pipeline execution

\- Dockerized runtime environment

\- Benchmark evaluation

\- Throughput analysis

\- Fault handling

\- Multi-node workload partitioning simulation

\- CSV benchmark export

\- Execution-time analysis



\## Technologies Used



\- Apache Beam 2.73.0

\- Python 3.10

\- Docker Desktop 29.4.1

\- Docker Bridge Network

\- DirectRunner



\## Benchmark Scenarios



\- 100 records

\- 1,000 records

\- 10,000 records

\- Invalid-record processing

\- Two-node workload partitioning simulation



\## Multi-Node Simulation



The project includes a two-node containerized simulation using:

\- node1

\- node2



Each node processes a different partition of the dataset using the same Apache Beam worker pipeline.



\## Generated Outputs



\- benchmark\_results.csv

\- node1\_results.csv

\- node2\_results.csv

\- execution\_time\_graph.png

\- throughput\_graph.png



\## Author



Mert Temiz

