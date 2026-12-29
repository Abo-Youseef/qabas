# QABAS | Team graduation project

Students submit multilingual feedback through an Angular interface. The FastAPI backend uses LangGraph to help classify the topic and assess urgency. PostgreSQL stores complaints and their status history.

## From a complaint to a report

When a complaint moves from open to closed, the warehouse needs one current case and a separate event history. Joining all events directly to cases would inflate the complaint count. The [data model](../docs/data-model/README.md) separates those grains.

The public [analytics demo](../data-engineering/README.md) generates synthetic records. The team application source, accounts and operational data are excluded. Application mode requires separate infrastructure and access controls. Use the synthetic demo for evaluation.
