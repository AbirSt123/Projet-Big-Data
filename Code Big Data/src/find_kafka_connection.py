# find_kafka_connection.py
import json
import socket
from kafka import KafkaProducer

def test_connection(host_port):
    """Test if we can connect to Kafka"""
    print(f"\nTesting connection to {host_port}...")
    
    # First test the socket
    try:
        host, port = host_port.split(':')
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        result = sock.connect_ex((host, int(port)))
        sock.close()
        if result != 0:
            print(f"  ❌ Socket connection failed")
            return False
    except:
        print(f"  ❌ Invalid host:port format")
        return False
    
    # Then test Kafka
    try:
        producer = KafkaProducer(
            bootstrap_servers=host_port,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            api_version=(2, 8, 1),
            request_timeout_ms=5000
        )
        
        # Try to send a message
        future = producer.send('ecommerce_events', {'test': 'connection_test'})
        result = future.get(timeout=5)
        
        print(f"  ✅ Success! Connected to {host_port}")
        print(f"     Sent to partition {result.partition}, offset {result.offset}")
        
        producer.close()
        return True
        
    except Exception as e:
        print(f"  ❌ Kafka error: {type(e).__name__}")
        return False

def main():
    print("=" * 60)
    print("Finding Kafka Connection for Windows")
    print("=" * 60)
    
    # Common Windows Docker connection strings
    connection_tests = [
        # Standard Docker Desktop for Windows connections
        'host.docker.internal:9093',
        'localhost:9093',
        '127.0.0.1:9093',
        
        # Alternative Docker Desktop addresses
        'docker.for.win.localhost:9093',
        'docker-desktop:9093',
        
        # WSL2 connections (if using WSL2)
        '172.17.0.1:9093',  # Docker gateway
        '192.168.65.2:9093',  # Docker Desktop default
        
        # Try the actual container IP
        # First get container IP:
        # docker inspect -f '{{range.NetworkSettings.Networks}}{{.IPAddress}}{{end}}' docker-kafka-1
    ]
    
    working_connections = []
    
    for connection in connection_tests:
        if test_connection(connection):
            working_connections.append(connection)
    
    print("\n" + "=" * 60)
    if working_connections:
        print(f"✅ Found {len(working_connections)} working connection(s):")
        for conn in working_connections:
            print(f"   → {conn}")
        
        print("\n📝 Use this in your generate_data.py:")
        print(f'   bootstrap_servers="{working_connections[0]}"')
    else:
        print("❌ No working connections found")
        print("\nTroubleshooting steps:")
        print("1. Check if Kafka container is running: docker ps")
        print("2. Check port mapping: docker port docker-kafka-1")
        print("3. Get container IP: docker inspect docker-kafka-1 | findstr IPAddress")
    
    print("=" * 60)

if __name__ == "__main__":
    main()