from pymongo import MongoClient
import os

# MongoDB connection
mongo_uri = os.environ["MONGO_URI"]

client = MongoClient(
    mongo_uri,
    serverSelectionTimeoutMS=5000
)

# Test connection
client.admin.command("ping")
print("MongoDB connection successful!")

# Select database and collection
db = client["aviation_db"]
collection = db["flight_pricing"]

# Count documents
count = collection.count_documents({})
print("Total documents:", count)

# Read documents
for document in collection.find():
    print(document)

client.close()
