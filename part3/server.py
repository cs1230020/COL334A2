# server.py
import socket
import threading
import queue
import json
import time
import sys

class FCFSServer:
    def __init__(self, config):
        self.config = config
        self.request_queue = queue.Queue()
        self.clients = {}
        self.lock = threading.Lock()
        
        # Load words from file
        try:
            with open(config['filename'], 'r') as f:
                content = f.read().strip()
                self.words = [word.strip() for word in content.split(',')]
            print(f"Loaded {len(self.words)} words from {config['filename']}")
        except FileNotFoundError:
            print(f"Error: File {config['filename']} not found!")
            sys.exit(1)
    
    def handle_client(self, client_socket, addr):
        """Handle incoming client connections"""
        client_id = f"{addr[0]}:{addr[1]}"
        print(f"New client connected: {client_id}")
        
        with self.lock:
            self.clients[client_id] = client_socket
        
        try:
            buffer = ""
            while True:
                # Receive data
                data = client_socket.recv(1024).decode()
                if not data:
                    break
                
                buffer += data
                
                # Process complete requests (ending with \n)
                while '\n' in buffer:
                    request, buffer = buffer.split('\n', 1)
                    if request:
                        # Add to queue with client socket reference and timestamp
                        self.request_queue.put((client_socket, request, time.time()))
                        print(f"Queued request from {client_id}: {request}")
                        
        except ConnectionResetError:
            print(f"Client {client_id} disconnected unexpectedly")
        except Exception as e:
            print(f"Error handling client {client_id}: {e}")
        finally:
            with self.lock:
                if client_id in self.clients:
                    del self.clients[client_id]
            client_socket.close()
            print(f"Client {client_id} disconnected")
    
    def process_requests(self):
        """Process requests in FCFS order"""
        while True:
            try:
                # Get next request from queue
                client_socket, request, arrival_time = self.request_queue.get()
                
                # Parse request
                try:
                    parts = request.strip().split(',')
                    if len(parts) != 2:
                        print(f"Invalid request format: {request}")
                        continue
                    
                    offset = int(parts[0])
                    k = int(parts[1])
                    
                    # Get words
                    response = self.get_words(offset, k)
                    
                    # Send response
                    try:
                        client_socket.send(response.encode())
                        print(f"Sent response: {len(response)} bytes")
                    except BrokenPipeError:
                        print("Client disconnected before receiving response")
                    except Exception as e:
                        print(f"Error sending response: {e}")
                        
                except ValueError as e:
                    print(f"Error parsing request '{request}': {e}")
                    
            except Exception as e:
                print(f"Error processing request: {e}")
    
    def get_words(self, offset, k):
        """Get k words starting from offset"""
        if offset >= len(self.words):
            return "EOF\n"
        
        end = min(offset + k, len(self.words))
        selected_words = self.words[offset:end]
        
        # If we've reached the end of the file, append EOF
        if end >= len(self.words):
            selected_words.append("EOF")
        
        return ','.join(selected_words) + '\n'
    
    def start(self):
        """Start the server"""
        # Start request processor thread
        processor = threading.Thread(target=self.process_requests, daemon=True)
        processor.start()
        print("Request processor thread started")
        
        # Create server socket
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        
        try:
            server_socket.bind((self.config['server_ip'], self.config['server_port']))
        except OSError as e:
            print(f"Error binding to {self.config['server_ip']}:{self.config['server_port']}: {e}")
            print("Make sure the IP address is correct for your system")
            sys.exit(1)
            
        server_socket.listen(50)
        
        print(f"FCFS Server listening on {self.config['server_ip']}:{self.config['server_port']}")
        print("Press Ctrl+C to stop the server")
        
        try:
            while True:
                client_socket, addr = server_socket.accept()
                
                # Create a new thread for each client
                client_thread = threading.Thread(
                    target=self.handle_client, 
                    args=(client_socket, addr),
                    daemon=True
                )
                client_thread.start()
                
        except KeyboardInterrupt:
            print("\n\nServer shutting down...")
        except Exception as e:
            print(f"Server error: {e}")
        finally:
            server_socket.close()
            print("Server stopped")

def main():
    # Load configuration
    try:
        with open('config.json', 'r') as f:
            config = json.load(f)
    except FileNotFoundError:
        print("Error: config.json file not found!")
        print("Creating default config.json...")
        config = {
            "server_ip": "0.0.0.0",
            "server_port": 8888,
            "k": 5,
            "p": 0,
            "filename": "words.txt",
            "num_repetitions": 5,
            "num_clients": 10,
            "c": 1
        }
        with open('config.json', 'w') as f:
            json.dump(config, f, indent=2)
    
    # If running on localhost, use 0.0.0.0 to bind to all interfaces
    if config['server_ip'] == '10.0.0.1':
        print("Note: Changing server IP from 10.0.0.1 to 0.0.0.0 for local testing")
        config['server_ip'] = '0.0.0.0'
    
    # Create and start server
    server = FCFSServer(config)
    server.start()

if __name__ == "__main__":
    main()