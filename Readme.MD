# Twitter to Kafka Streaming Project

This project demonstrates how to fetch tweets from Twitter using the Twitter API v2 and stream them into an Apache Kafka cluster. It’s designed for beginners who want to learn about Kafka, its replication features, and how to use the Twitter API.

---

## 1. Twitter Developer Portal Signup

1. Go to [Twitter Developer Portal](https://developer.twitter.com/en/portal/dashboard).
2. Sign up or log in with your Twitter account.
3. Click **Create Project & App** and follow the instructions.
4. Subscribe to the **Free Plan** (screenshot below).
   - **Limits:** 100 posts per month.
   - **Rate Limiting:** After one API request, you must wait 15 minutes before the next request.

![twitterDeveloperPortal](screenshots/image.png)
*Insert your screenshot here and explain your subscription.*

---

## 2. Project Overview

- **Language:** Python
- **Kafka Cluster:** 2 brokers (`kafka1`, `kafka2`) + Zookeeper (managed via Docker Compose)
- **Kafka UI:** For easy topic management and monitoring
- **Twitter API:** Fetches recent tweets matching a query

---

## 3. Kafka Concepts for Beginners

- **Broker:** A Kafka server that stores data and serves clients.
- **Topic:** A category/feed name to which records are sent.
- **Partition:** Topics are split into partitions for scalability.
- **Replication:** Each partition can be replicated across brokers for fault tolerance.

### Replication Factor Table

| Partition | Broker 1 (kafka1) | Broker 2 (kafka2) |
|-----------|-------------------|-------------------|
| P0        | Leader            | Replica           |
| P1        | Replica           | Leader            |
| P2        | Leader            | Replica           |

- **Replication Factor:** 2 (each partition is stored on both brokers)
- **Leader:** Handles all reads and writes for the partition.
- **Replica:** Backup copy for failover.
![replicationandleader](screenshots/image-1.png)
---

## 4. Step-by-Step Setup

### a. Clone the Repository

```sh
git clone <your-repo-url>
cd kafkatwitter
```

### b. Set Up Python Environment

```sh
python3 -m venv twitterenv
source twitterenv/bin/activate
pip install -r requirements.txt
```

### c. Start Kafka Cluster

```sh
docker-compose up -d
```

- This starts Zookeeper, two Kafka brokers, and Kafka UI.

### d. Access Kafka UI

- Open [http://localhost:8081](http://localhost:8081) in your browser.
- Use the UI to view brokers, topics, partitions, and replication status.
- *Insert your Kafka UI screenshot here and explain what you see.*

### e. Create Kafka Topics

You can create topics using the command line or Kafka UI.

**Command Line Example:**

```sh
docker exec -ti kafka1 bash
kafka-topics --create \
  --bootstrap-server kafka1:9092 \
  --replication-factor 2 \
  --partitions 3 \
  --topic tweets_topics
```

- When you create a topic in one broker, Kafka automatically replicates partitions to the other broker based on the replication factor.

### f. Run the Twitter Producer

```sh
python prodtwit.py
```

- This script fetches tweets and sends them to the Kafka topic.
- If you hit the Twitter API rate limit, the script waits 15 minutes before retrying.

### g. Consume Tweets from Kafka

```sh
kafka-console-consumer --bootstrap-server localhost:9092 --topic tweet_topic --from-beginning
```

---

## 5. Project Flow

1. **Fetch Tweets:** [`fetch_tweets`](prodtwit.py) gets tweets from Twitter API.
2. **Send to Kafka:** [`send_to_kafka`](prodtwit.py) sends each tweet to Kafka.
3. **Kafka Replication:** Each tweet is stored in the topic and replicated across brokers.
4. **Monitor:** Use Kafka UI to monitor topics, partitions, and replication.

---

## 6. Troubleshooting

- **Rate Limits:** If you see "Rate limit hit," the script will wait 15 minutes.
- **Kafka Not Running:** Ensure Docker containers are up (`docker-compose ps`).
- **Topic Not Found:** Create the topic using Kafka UI or CLI.

---

## 7. Useful Commands

- List topics:
  ```sh
  kafka-topics --list --bootstrap-server localhost:9092
  ```
- Describe topic:
  ```sh
  kafka-topics --describe --bootstrap-server localhost:9092 --topic tweet_topic
  ```
- Delete topic:
  ```sh
  kafka-topics --delete --bootstrap-server localhost:9092 --topic tweet_topic
  ```

---

## 8. Screenshots

- **Kafka UI:** *Insert screenshot and explanation here.*
![alt text](screenshots/image-2.png)
- **Consumer Script Active:** *Insert screenshot and explanation here.*

![alt text](screenshots/image-3.png)

- **Same Consumer Logs via Kafka CLI:** *Insert screenshot and explanation here.*


![alt text](screenshots/image-4.png)

---

Happy Learning!