# client.py
import socket
import threading
import time
import json
import sys
import random
import os

class ClientResult:
    def __init__(self):
        self.results = []
        self.lock = threading.Lock()
    
    def add_result(self, result):
        with self.lock:
            self.results.append(result)
    
    def get_results(self):
        with self.lock:
            return self.results.copy()

def normal_client(client_id, config, result_collector):
    """Normal client - sends requests sequentially"""
    try:
        # Connect to server
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        
        # If server_ip is 0.0.0.0, connect to localhost
        server_ip = config['server_ip']
        if server_ip == '0.0.0.0':
            server_ip = '127.0.0.1'
            
        sock.connect((server_ip, config['server_port']))
        print(f"Normal Client {client_id}: Connected to server")
        
        start_time = time.time()
        offset = 0
        all_words = []
        request_count = 0
        
        while True:
            # Send request
            request = f"{offset},{config['k']}\n"
            sock.send(request.encode())
            request_count += 1
            print(f"Normal Client {client_id}: Sent request {request_count} - offset={offset}, k={config['k']}")
            
            # Wait for response
            response = ""
            while '\n' not in response:
                chunk = sock.recv(4096).decode()
                if not chunk:
                    break
                response += chunk
            
            response = response.strip()
            print(f"Normal Client {client_id}: Received response {request_count} - {len(response)} bytes")
            
            if not response:
                break
                
            words = response.split(',')
            
            # Check for EOF
            if 'EOF' in words:
                # Remove EOF and add remaining words
                words = [w for w in words if w != 'EOF']
                all_words.extend(words)
                print(f"Normal Client {client_id}: Received EOF, total words: {len(all_words)}")
                break
            
            all_words.extend(words)
            offset += config['k']
        
        sock.close()
        completion_time = time.time() - start_time
        
        result = {
            'client_id': client_id,
            'type': 'normal',
            'completion_time': completion_time,
            'words_count': len(all_words),
            'request_count': request_count
        }
        
        result_collector.add_result(result)
        print(f"Normal Client {client_id}: Completed in {completion_time:.3f}s with {len(all_words)} words")
        
    except ConnectionRefusedError:
        print(f"Normal Client {client_id}: Could not connect to server at {server_ip}:{config['server_port']}")
    except Exception as e:
        print(f"Normal Client {client_id}: Error - {e}")
        result = {
            'client_id': client_id,
            'type': 'normal',
            'completion_time': -1,
            'words_count': 0,
            'request_count': 0
        }
        result_collector.add_result(result)

def greedy_client(client_id, config, c, result_collector):
    """Greedy client - sends c requests back-to-back without waiting"""
    try:
        # Connect to server
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        
        # Handle 0.0.0.0 as localhost
        server_ip = config['server_ip']
        if server_ip == '0.0.0.0':
            server_ip = '127.0.0.1'
            
        sock.connect((server_ip, config['server_port']))
        print(f"Greedy Client {client_id}: Connected to server (c={c})")
        
        start_time = time.time()
        all_words = []
        offset = 0
        total_requests_sent = 0
        total_responses_received = 0
        eof_received = False
        
        # Buffer for handling partial data
        buffer = ""
        
        # Continue until we get the entire file
        while not eof_received:
            # Send a burst of c requests (or fewer if near end of file)
            burst_size = c
            requests_in_burst = []
            
            print(f"Greedy Client {client_id}: Sending burst of up to {burst_size} requests...")
            
            for i in range(burst_size):
                request = f"{offset},{config['k']}\n"
                sock.send(request.encode())
                requests_in_burst.append((offset, config['k']))
                total_requests_sent += 1
                print(f"Greedy Client {client_id}: Sent request - offset={offset}, k={config['k']}")
                offset += config['k']
                time.sleep(0.001)  # Small delay to prevent packet merging
            
            # Now collect responses for this burst
            responses_in_burst = 0
            
            while responses_in_burst < len(requests_in_burst) and not eof_received:
                try:
                    # Read data into buffer
                    chunk = sock.recv(4096)
                    if not chunk:
                        print(f"Greedy Client {client_id}: Connection closed by server")
                        eof_received = True
                        break
                        
                    buffer += chunk.decode()
                    
                    # Process complete responses from buffer
                    while '\n' in buffer and responses_in_burst < len(requests_in_burst):
                        response, buffer = buffer.split('\n', 1)
                        responses_in_burst += 1
                        total_responses_received += 1
                        
                        if not response:
                            continue
                        
                        print(f"Greedy Client {client_id}: Received response {total_responses_received} - {len(response)} bytes")
                        
                        words = response.split(',')
                        
                        if 'EOF' in words:
                            # Remove EOF and add remaining words
                            words = [w for w in words if w != 'EOF']
                            if words:
                                all_words.extend(words)
                            eof_received = True
                            print(f"Greedy Client {client_id}: Received EOF, total words: {len(all_words)}")
                            break
                        else:
                            all_words.extend(words)
                            
                except socket.timeout:
                    print(f"Greedy Client {client_id}: Timeout waiting for response")
                    eof_received = True
                    break
                except Exception as e:
                    print(f"Greedy Client {client_id}: Error receiving response: {e}")
                    eof_received = True
                    break
            
            # Small delay before next burst
            if not eof_received:
                time.sleep(0.01)
        
        sock.close()
        completion_time = time.time() - start_time
        
        result = {
            'client_id': client_id,
            'type': 'greedy',
            'completion_time': completion_time,
            'words_count': len(all_words),
            'request_count': total_requests_sent,
            'responses_received': total_responses_received,
            'c': c
        }
        
        result_collector.add_result(result)
        print(f"Greedy Client {client_id}: Completed in {completion_time:.3f}s with {len(all_words)} words")
        print(f"Greedy Client {client_id}: Sent {total_requests_sent} requests in bursts of {c}, received {total_responses_received} responses")
        
    except Exception as e:
        print(f"Greedy Client {client_id}: Error - {e}")
        import traceback
        traceback.print_exc()
        result = {
            'client_id': client_id,
            'type': 'greedy',
            'completion_time': -1,
            'words_count': 0,
            'request_count': 0,
            'responses_received': 0,
            'c': c,
            'error': str(e)
        }
        result_collector.add_result(result)

def run_experiment(config):
    """Run one experiment with 9 normal clients and 1 greedy client"""
    print(f"\n{'='*60}")
    print(f"Running experiment with c={config['c']}")
    print(f"{'='*60}\n")
    
    threads = []
    result_collector = ClientResult()
    
    # Add a small random delay to prevent all clients from starting at exact same time
    start_delay = 0.05
    
    # Start 9 normal clients
    print("Starting 9 normal clients...")
    for i in range(9):
        t = threading.Thread(
            target=normal_client,
            args=(i, config, result_collector)
        )
        threads.append(t)
        t.start()
        time.sleep(start_delay)
    
    # Start 1 greedy client (client id = 9)
    print(f"\nStarting 1 greedy client with c={config['c']}...")
    t = threading.Thread(
        target=greedy_client,
        args=(9, config, config['c'], result_collector)
    )
    threads.append(t)
    t.start()
    
    # Wait for all clients to finish
    print("\nWaiting for all clients to complete...")
    for t in threads:
        t.join()
    
    results = result_collector.get_results()
    
    # Sort results by client ID for consistent output
    results.sort(key=lambda x: x['client_id'])
    
    return results

def print_results(results):
    """Print results in a formatted table"""
    print(f"\n{'='*60}")
    print("RESULTS SUMMARY")
    print(f"{'='*60}")
    print(f"{'Client ID':<10} {'Type':<10} {'Completion Time':<20} {'Words':<10}")
    print(f"{'-'*60}")
    
    for result in results:
        if result['completion_time'] > 0:
            print(f"{result['client_id']:<10} {result['type']:<10} "
                  f"{result['completion_time']:<20.3f} {result['words_count']:<10}")
        else:
            print(f"{result['client_id']:<10} {result['type']:<10} "
                  f"{'FAILED':<20} {result['words_count']:<10}")
    
    # Calculate and print statistics
    valid_times = [r['completion_time'] for r in results if r['completion_time'] > 0]
    if valid_times:
        avg_time = sum(valid_times) / len(valid_times)
        print(f"\nAverage completion time: {avg_time:.3f}s")
        
        # Separate normal and greedy clients
        normal_times = [r['completion_time'] for r in results 
                       if r['type'] == 'normal' and r['completion_time'] > 0]
        greedy_times = [r['completion_time'] for r in results 
                       if r['type'] == 'greedy' and r['completion_time'] > 0]
        
        if normal_times:
            print(f"Average normal client time: {sum(normal_times)/len(normal_times):.3f}s")
        if greedy_times:
            print(f"Average greedy client time: {sum(greedy_times)/len(greedy_times):.3f}s")

def main():
    # Load configuration
    try:
        with open('config.json', 'r') as f:
            config = json.load(f)
    except FileNotFoundError:
        print("Error: config.json file not found!")
        sys.exit(1)
    
    # Run experiment
    results = run_experiment(config)
    
    # Print results
    print_results(results)
    
    # Save results to file for analysis
    output_file = f"results_c{config['c']}.json"
    with open(output_file, 'w') as f:
        json.dump(results, f, indent=2)
    print(f"\nResults saved to {output_file}")

if __name__ == "__main__":
    main()