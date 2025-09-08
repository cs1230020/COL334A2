# analysis.py
import json
import subprocess
import numpy as np
import matplotlib.pyplot as plt
import time
import os
import sys
import signal
from datetime import datetime

def calculate_jfi(completion_times):
    """
    Calculate Jain's Fairness Index
    JFI = (sum of xi)^2 / (n * sum of xi^2)
    where xi are the completion times and n is the number of clients
    """
    n = len(completion_times)
    if n == 0 or all(t == 0 for t in completion_times):
        return 0
    
    # Filter out any negative times (failed clients)
    valid_times = [t for t in completion_times if t > 0]
    if not valid_times:
        return 0
    
    sum_squared = sum(valid_times) ** 2
    sum_of_squares = sum(t**2 for t in valid_times)
    
    if sum_of_squares == 0:
        return 0
    
    jfi = sum_squared / (len(valid_times) * sum_of_squares)
    return jfi

def kill_existing_servers():
    """Kill any existing Python server processes"""
    try:
        # Kill any existing server processes
        subprocess.run(['pkill', '-f', 'python.*server.py'], 
                      stdout=subprocess.DEVNULL, 
                      stderr=subprocess.DEVNULL)
        time.sleep(0.5)
    except:
        pass

def run_single_experiment(c_value, run_number, total_runs):
    """Run a single experiment with given c value"""
    print(f"    Run {run_number}/{total_runs}...", end='', flush=True)
    
    # Update config with current c value
    with open('config.json', 'r') as f:
        config = json.load(f)
    
    config['c'] = c_value
    
    with open('config.json', 'w') as f:
        json.dump(config, f, indent=2)
    
    # Kill any existing servers
    kill_existing_servers()
    
    # Start server
    server_process = subprocess.Popen(
        [sys.executable, 'server.py'],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )
    
    # Wait for server to start
    time.sleep(2)
    
    try:
        # Run client
        result = subprocess.run(
            [sys.executable, 'client.py'],
            capture_output=True,
            text=True,
            timeout=60  # 60 second timeout
        )
        
        if result.returncode != 0:
            print(f" Failed (return code: {result.returncode})")
            return None
        
        # Try to load results from the saved JSON file
        results_file = f"results_c{c_value}.json"
        if os.path.exists(results_file):
            with open(results_file, 'r') as f:
                results = json.load(f)
            
            # Extract completion times
            completion_times = []
            for r in results:
                if r['completion_time'] > 0:
                    completion_times.append(r['completion_time'])
            
            if len(completion_times) == 10:  # Should have 10 clients
                jfi = calculate_jfi(completion_times)
                print(f" JFI={jfi:.3f}")
                
                # Clean up results file
                os.remove(results_file)
                
                return {
                    'completion_times': completion_times,
                    'jfi': jfi
                }
            else:
                print(f" Failed (only {len(completion_times)} clients completed)")
                return None
        else:
            # Fallback: parse completion times from output
            completion_times = []
            for line in result.stdout.split('\n'):
                if 'completed in' in line and 's with' in line:
                    try:
                        time_str = line.split('completed in')[1].split('s with')[0].strip()
                        completion_times.append(float(time_str))
                    except:
                        continue
            
            if len(completion_times) == 10:
                jfi = calculate_jfi(completion_times)
                print(f" JFI={jfi:.3f}")
                return {
                    'completion_times': completion_times,
                    'jfi': jfi
                }
            else:
                print(f" Failed (parsed only {len(completion_times)} times)")
                return None
    
    except subprocess.TimeoutExpired:
        print(" Timeout!")
        return None
    except Exception as e:
        print(f" Error: {e}")
        return None
    finally:
        # Kill server
        server_process.terminate()
        try:
            server_process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            server_process.kill()
        time.sleep(0.5)

def save_raw_data(all_results):
    """Save raw experimental data for future reference"""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"part3_raw_data_{timestamp}.json"
    
    with open(filename, 'w') as f:
        json.dump(all_results, f, indent=2)
    
    print(f"\nRaw data saved to {filename}")

def plot_results():
    """Run experiments and plot results"""
    print("Part 3: FCFS Scheduling Analysis")
    print("=" * 60)
    
    c_values = list(range(1, 11))
    num_repetitions = 5
    
    all_results = {}
    all_jfis_mean = []
    all_jfis_std = []
    all_errors = []
    
    for c in c_values:
        print(f"\nTesting c={c} (greedy client sends {c} parallel requests)")
        
        jfis = []
        valid_runs = 0
        
        for rep in range(1, num_repetitions + 1):
            result = run_single_experiment(c, rep, num_repetitions)
            
            if result and result['jfi'] is not None:
                jfis.append(result['jfi'])
                valid_runs += 1
        
        if valid_runs > 0:
            mean_jfi = np.mean(jfis)
            std_jfi = np.std(jfis) if len(jfis) > 1 else 0
            
            # 95% confidence interval
            if valid_runs > 1:
                error = 1.96 * std_jfi / np.sqrt(valid_runs)
            else:
                error = 0
            
            all_jfis_mean.append(mean_jfi)
            all_jfis_std.append(std_jfi)
            all_errors.append(error)
            
            all_results[c] = {
                'jfis': jfis,
                'mean': mean_jfi,
                'std': std_jfi,
                'error': error,
                'valid_runs': valid_runs
            }
            
            print(f"  Summary: mean JFI = {mean_jfi:.3f} ± {error:.3f} ({valid_runs}/{num_repetitions} successful runs)")
        else:
            print(f"  Failed: No valid runs completed")
            # Add placeholder values
            all_jfis_mean.append(0)
            all_jfis_std.append(0)
            all_errors.append(0)
    
    # Save raw data
    save_raw_data(all_results)
    
    # Plot results
    plt.figure(figsize=(10, 6))
    
    # Main plot with error bars
    plt.errorbar(c_values, all_jfis_mean, yerr=all_errors, 
                 marker='o', markersize=8, capsize=5, 
                 linewidth=2, elinewidth=2, capthick=2,
                 color='darkblue', ecolor='gray',
                 label='Mean JFI with 95% CI')
    
    # Fill between for standard deviation
    plt.fill_between(c_values, 
                     np.array(all_jfis_mean) - np.array(all_jfis_std),
                     np.array(all_jfis_mean) + np.array(all_jfis_std),
                     alpha=0.2, color='lightblue', 
                     label='±1 std dev')
    
    plt.xlabel('Number of parallel requests by greedy client (c)', fontsize=12)
    plt.ylabel('Jain Fairness Index (JFI)', fontsize=12)
    plt.title('Impact of Greedy Client on Fairness (FCFS Scheduling)', fontsize=14, pad=20)
    
    # Add grid
    plt.grid(True, alpha=0.3, linestyle='--')
    
    # Set y-axis limits
    plt.ylim(0, 1.1)
    plt.xlim(0.5, 10.5)
    
    # Add horizontal line at JFI = 1 (perfect fairness)
    plt.axhline(y=1, color='green', linestyle=':', alpha=0.7, label='Perfect fairness')
    
    # Add annotations
    plt.text(0.02, 0.98, 'Higher JFI = More Fair\nJFI = 1: Perfect fairness\nJFI → 1/n: Worst case', 
             transform=plt.gca().transAxes, 
             fontsize=10, verticalalignment='top',
             bbox=dict(boxstyle='round,pad=0.5', facecolor='wheat', alpha=0.8))
    
    # Add legend
    plt.legend(loc='lower left', fontsize=10)
    
    # Tight layout
    plt.tight_layout()
    
    # Save plot
    plt.savefig('p3_plot.png', dpi=300, bbox_inches='tight')
    print(f"\nPlot saved as p3_plot.png")
    
    # Create a secondary analysis plot showing impact on individual clients
    plot_client_times_analysis(all_results, c_values)
    
def plot_client_times_analysis(all_results, c_values):
    """Create additional plot showing how completion times vary"""
    # This is optional but provides more insight
    
    plt.figure(figsize=(12, 6))
    
    # Plot 1: Average completion times
    plt.subplot(1, 2, 1)
    
    # For a representative c value, show distribution
    if 5 in all_results and all_results[5].get('jfis'):
        # Use c=5 as example
        c_example = 5
        print(f"\nGenerating distribution plot for c={c_example}...")
        
        # Run one more experiment to get detailed times
        result = run_single_experiment(c_example, 1, 1)
        if result and 'completion_times' in result:
            times = result['completion_times']
            clients = list(range(1, len(times) + 1))
            
            plt.bar(clients, times, color=['red' if i == 10 else 'blue' for i in clients])
            plt.xlabel('Client ID')
            plt.ylabel('Completion Time (seconds)')
            plt.title(f'Completion Times Distribution (c={c_example})')
            plt.legend(['Normal Client', 'Greedy Client'])
    
    # Plot 2: JFI trend with annotations
    plt.subplot(1, 2, 2)
    
    jfis = [all_results.get(c, {}).get('mean', 0) for c in c_values]
    plt.plot(c_values, jfis, 'o-', linewidth=2, markersize=8)
    
    # Annotate key points
    if jfis[0] > 0:
        plt.annotate(f'c=1: JFI={jfis[0]:.3f}', 
                    xy=(1, jfis[0]), xytext=(2, jfis[0] + 0.05),
                    arrowprops=dict(arrowstyle='->', color='gray', lw=1))
    
    if jfis[-1] > 0:
        plt.annotate(f'c=10: JFI={jfis[-1]:.3f}', 
                    xy=(10, jfis[-1]), xytext=(8, jfis[-1] - 0.1),
                    arrowprops=dict(arrowstyle='->', color='gray', lw=1))
    
    plt.xlabel('Number of parallel requests (c)')
    plt.ylabel('JFI')
    plt.title('JFI Degradation with Greedy Client')
    plt.grid(True, alpha=0.3)
    plt.ylim(0, 1.1)
    
    plt.tight_layout()
    plt.savefig('p3_analysis.png', dpi=300, bbox_inches='tight')
    print("Additional analysis saved as p3_analysis.png")

def main():
    # Clean up any existing server processes before starting
    print("Cleaning up any existing server processes...")
    kill_existing_servers()
    
    # Check if required files exist
    required_files = ['server.py', 'client.py', 'config.json', 'words.txt']
    missing_files = [f for f in required_files if not os.path.exists(f)]
    
    if missing_files:
        print(f"Error: Missing required files: {', '.join(missing_files)}")
        sys.exit(1)
    
    # Check if words.txt has content
    try:
        with open('words.txt', 'r') as f:
            content = f.read().strip()
            if not content:
                print("Error: words.txt is empty!")
                sys.exit(1)
            word_count = len(content.split(','))
            print(f"Found {word_count} words in words.txt")
    except Exception as e:
        print(f"Error reading words.txt: {e}")
        sys.exit(1)
    
    # Load and validate config
    try:
        with open('config.json', 'r') as f:
            config = json.load(f)
        
        # Ensure all required fields exist
        required_fields = ['server_ip', 'server_port', 'k', 'filename', 'num_clients']
        for field in required_fields:
            if field not in config:
                print(f"Error: Missing '{field}' in config.json")
                sys.exit(1)
        
        print(f"Configuration loaded:")
        print(f"  Server: {config['server_ip']}:{config['server_port']}")
        print(f"  Words per request (k): {config['k']}")
        print(f"  Number of clients: {config['num_clients']}")
        
    except Exception as e:
        print(f"Error loading config.json: {e}")
        sys.exit(1)
    
    # Run the analysis
    try:
        plot_results()
        
        print("\n" + "="*60)
        print("Analysis complete!")
        print("="*60)
        print("\nKey observations:")
        print("1. As c increases, the JFI should decrease (less fairness)")
        print("2. With c=1, all clients behave similarly (high fairness)")
        print("3. With large c, the greedy client monopolizes the server")
        print("4. FCFS scheduling is vulnerable to greedy client behavior")
        print("\nFiles generated:")
        print("  - p3_plot.png: Main JFI vs c plot")
        print("  - p3_analysis.png: Additional analysis plots")
        print("  - part3_raw_data_*.json: Raw experimental data")
        
    except KeyboardInterrupt:
        print("\n\nAnalysis interrupted by user")
        kill_existing_servers()
        sys.exit(0)
    except Exception as e:
        print(f"\nError during analysis: {e}")
        kill_existing_servers()
        sys.exit(1)
    finally:
        # Final cleanup
        kill_existing_servers()

if __name__ == "__main__":
    main()