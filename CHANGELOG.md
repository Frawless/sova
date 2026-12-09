# Changelog

## 0.3.0

## 0.2.0

- Allow users to define size of pool used for Admin clients to run Kafka metrics collection in parallel. 
Metrics exposed by Sova are now pre-rendered - render happens only once per collection cycle. 
Both changes significantly improves performance.

## 0.1.0

- Initial implementation of Kafka metrics reporter based on `kafka_exporter` upstream tool based on [SIP-158](https://github.com/strimzi/proposals/blob/main/158-kafka-exporter-re-implementation.md).