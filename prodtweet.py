import json
import time
from datetime import datetime
from confluent_kafka import Producer
import requests

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:19092'
KAFKA_TOPIC = 'tweet_topic'
BEARER_TOKEN = "AAAAAAAAAAAAAAAAAAAAAN6M4QEAAAAAuOBl3stF3TY0mnfdX7J4AGwcYWA%3DjxXr8MvzB1Mg3CdN4v0l7408BenGSILTipd7Z9kAeRZJPHnjfB"

# Kafka Producer
producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})

def fetch_tweets():
    """Fetch tweets from Twitter API v2"""
    url = "https://api.twitter.com/2/tweets/search/recent"
    headers = {"Authorization": f"Bearer {BEARER_TOKEN}"}
    params = {
        "query": "lamborghini -is:retweet lang:en",
        "max_results": 10,
        "tweet.fields": "created_at,author_id,public_metrics"
    }
    
    try:
        response = requests.get(url, headers=headers, params=params)
        if response.status_code == 200:
            data = response.json()
            return data.get('data', [])
        elif response.status_code == 429:
            print("Rate limit hit, waiting 15 minutes...")
            time.sleep(900)  # Wait 15 minutes
            return fetch_tweets()
        else:
            print(f"API Error: {response.status_code}")
            return []
    except Exception as e:
        print(f"Error: {e}")
        return []

def send_to_kafka(tweet):
    """Send tweet to Kafka"""
    tweet_data = {
        "id": tweet.get("id"),
        "text": tweet.get("text"),
        "created_at": tweet.get("created_at"),
        "likes": tweet.get("public_metrics", {}).get("like_count", 0),
        "processed_at": datetime.now().isoformat()
    }
    
    producer.produce(
        KAFKA_TOPIC,
        key=str(tweet_data["id"]),
        value=json.dumps(tweet_data)
    )
    producer.flush()
    print(f"Sent tweet: {tweet_data['text'][:50]}...")

def main():
    print("Starting Twitter to Kafka streaming...")
    
    tweets = fetch_tweets()
    if not tweets:
        print("No tweets found")
        return
    
    for i in range(len(tweets)):
        print(f"\nProcessing tweet {i+1}/10")
        send_to_kafka(tweets[i])
        
        if i < 9:  # Don't wait after the last tweet
            print("Waiting 5 seconds...")
            time.sleep(5)
    
    print("\nCompleted: 10 tweets sent to Kafka")

if __name__ == "__main__":
    main()