# simple_display.py
from confluent_kafka import Consumer
import json
import os
import time

def clear_screen():
    os.system('cls' if os.name == 'nt' else 'clear')

def safe_get(tweet, key, default="N/A"):
    """Safely get a value from tweet dictionary"""
    return tweet.get(key, default)

def main():
    conf = {
        'bootstrap.servers': 'localhost:19092',
        'group.id': 'display-group',
        'auto.offset.reset': 'earliest'
    }
    
    consumer = Consumer(conf)
    consumer.subscribe(['tweet_topic'])
    
    print("🔄 Starting real-time tweet display...")
    print("Press Ctrl+C to exit\n")
    
    tweet_count = 0
    
    try:
        while True:
            msg = consumer.poll(1.0)
            
            if msg and not msg.error():
                tweet_count += 1
                tweet_data = json.loads(msg.value().decode('utf-8'))
                
                clear_screen()
                print("🚀 REAL-TIME TWEET STREAM")
                print("=" * 60)
                print(f"📊 Total tweets received: {tweet_count}")
                print("=" * 60)
                
                # Safe access to all fields
                print(f"🆔 ID: {safe_get(tweet_data, 'id')}")
                print(f"⏰ Posted: {safe_get(tweet_data, 'created_at')}")
                print(f"❤️  Likes: {safe_get(tweet_data, 'likes')}")
                print(f"👤 Username: {safe_get(tweet_data, 'username')}")
                
                print("\n📝 Content:")
                print("-" * 60)
                print(safe_get(tweet_data, 'text', 'No text available'))
                print("-" * 60)
                
                print(f"🕒 Processed: {safe_get(tweet_data, 'processed_at')}")
                print(f"📫 Partition: {msg.partition()}")
                print(f"📌 Offset: {msg.offset()}")
                
                print("\n⏳ Waiting for next tweet...")
                
    except KeyboardInterrupt:
        print(f"\n🎉 Stream ended. Received {tweet_count} tweets.")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()