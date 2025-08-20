#!/usr/bin/env python3
"""
Enhanced Token and ETH Balance Scanner
Reads private keys from 10000-accounts.txt and scans for ETH and token balances
Saves any balances > 0.000 ETH to tokens-found.txt
Extracts ONLY private keys from the file, ignoring all other text
"""

import json
import asyncio
import aiohttp
import csv
import re
from eth_account import Account
from web3 import Web3
from typing import List, Dict, Set
from tqdm import tqdm
import time

class TokenBalanceScanner:
    def __init__(self, rpc_url: str, batch_size: int = 50):
        self.rpc_url = rpc_url
        self.batch_size = batch_size
        self.web3 = Web3(Web3.HTTPProvider(rpc_url))
        self.session = None
        
        # No tokens to check - only ETH balances
        self.common_tokens = {}
        
        # ERC-20 balanceOf function signature (not needed since we're only checking ETH)
        # self.balance_of_signature = "0x70a08231"
    
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    def private_key_to_address(self, private_key: str) -> str:
        """Convert private key to address"""
        try:
            if not private_key.startswith('0x'):
                private_key = '0x' + private_key
            account = Account.from_key(private_key)
            return account.address
        except Exception as e:
            print(f"Invalid private key: {private_key[:10]}... - {e}")
            return None
    
    def load_private_keys(self, filename: str) -> List[str]:
        """Load private keys from 10000-accounts.txt - extract only private keys"""
        private_keys = []
        try:
            with open(filename, 'r') as f:
                content = f.read()
                
                # Extract only private keys using regex pattern
                import re
                # Pattern to match 64-character hex strings (private keys)
                # With or without 0x prefix
                private_key_pattern = r'(?:0x)?([a-fA-F0-9]{64})'
                
                matches = re.findall(private_key_pattern, content)
                
                for match in matches:
                    # Ensure 0x prefix
                    if not match.startswith('0x'):
                        private_key = '0x' + match
                    else:
                        private_key = match
                    
                    # Validate it's a proper private key length
                    if len(private_key) == 66:  # 0x + 64 hex chars
                        private_keys.append(private_key)
            
            print(f"✅ Extracted {len(private_keys)} private keys from {filename}")
            return private_keys
            
        except FileNotFoundError:
            print(f"❌ Error: File '{filename}' not found")
            return []
        except Exception as e:
            print(f"❌ Error loading private keys: {e}")
            return []
    
    async def get_eth_balance(self, address: str) -> float:
        """Get ETH balance for an address - converts from wei to ETH"""
        try:
            payload = {
                "jsonrpc": "2.0",
                "method": "eth_getBalance",
                "params": [address, "latest"],
                "id": 1
            }
            
            async with self.session.post(
                self.rpc_url,
                json=payload,
                headers={'Content-Type': 'application/json'},
                timeout=10
            ) as response:
                if response.status == 200:
                    result = await response.json()
                    if 'result' in result:
                        balance_wei = int(result['result'], 16)
                        # Convert wei to ETH (1 ETH = 10^18 wei)
                        balance_eth = balance_wei / 10**18
                        return balance_eth
                return 0
        except Exception as e:
            print(f"Error getting ETH balance for {address}: {e}")
            return 0
    
    async def get_token_balance(self, address: str, token_address: str, decimals: int) -> float:
        """Get ERC-20 token balance for an address"""
        try:
            # Create balanceOf call data
            call_data = self.balance_of_signature + address[2:].zfill(64)
            
            payload = {
                "jsonrpc": "2.0",
                "method": "eth_call",
                "params": [{
                    "to": token_address,
                    "data": call_data
                }, "latest"],
                "id": 1
            }
            
            async with self.session.post(
                self.rpc_url,
                json=payload,
                headers={'Content-Type': 'application/json'},
                timeout=10
            ) as response:
                if response.status == 200:
                    result = await response.json()
                    if 'result' in result and result['result'] != '0x':
                        balance_raw = int(result['result'], 16)
                        return balance_raw / (10 ** decimals)
                return 0
        except Exception as e:
            print(f"Error getting token balance for {address} at {token_address}: {e}")
            return 0
    
    async def scan_address_balances(self, address: str, private_key: str) -> List[Dict]:
        """Scan an address for ETH balance only"""
        balances_found = []
        
        # Check ETH balance only - threshold set to > 0.0001 ETH
        eth_balance = await self.get_eth_balance(address)
        if eth_balance > 0.0001:
            balances_found.append({
                'private_key': private_key,
                'address': address,
                'token_name': 'ETH',
                'token_address': '0x0000000000000000000000000000000000000000',
                'balance': eth_balance,
                'decimals': 18
            })
        
        return balances_found
    
    async def scan_batch_addresses(self, private_keys: List[str]) -> List[Dict]:
        """Scan a batch of addresses for balances"""
        all_balances = []
        
        # Convert private keys to addresses
        valid_accounts = []
        for pk in private_keys:
            address = self.private_key_to_address(pk)
            if address:
                valid_accounts.append((pk, address))
        
        print(f"Scanning {len(valid_accounts)} addresses for balances...")
        
        # Scan each address
        for private_key, address in tqdm(valid_accounts, desc="Scanning addresses"):
            balances = await self.scan_address_balances(address, private_key)
            all_balances.extend(balances)
            
            # Rate limiting (reduced since we're only checking ETH)
            await asyncio.sleep(0.05)
        
        return all_balances
    
    async def scan_all_accounts(self, private_keys: List[str]) -> List[Dict]:
        """Scan all accounts in batches"""
        all_results = []
        
        for i in tqdm(range(0, len(private_keys), self.batch_size), desc="Processing batches"):
            batch = private_keys[i:i + self.batch_size]
            batch_results = await self.scan_batch_addresses(batch)
            all_results.extend(batch_results)
            
            # Progress update
            if batch_results:
                print(f"Found {len(batch_results)} balances in batch {i//self.batch_size + 1}")
        
        return all_results
    
    def save_results_to_csv(self, results: List[Dict], filename: str = "tokens-found.txt"):
        """Save results to CSV file"""
        if not results:
            print("No balances found to save.")
            return
        
        try:
            with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
                fieldnames = ['private_key', 'address', 'token_name', 'token_address', 'balance', 'decimals']
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
                
                writer.writeheader()
                writer.writerows(results)
            
            print(f"✅ Results saved to {filename}")
            
        except Exception as e:
            print(f"❌ Error saving results: {e}")
    
    def print_summary(self, results: List[Dict]):
        """Print summary of findings"""
        if not results:
            print("\n📊 SUMMARY: No balances found")
            return
        
        print(f"\n📊 SUMMARY:")
        print("=" * 50)
        
        # Count by token
        token_counts = {}
        token_totals = {}
        unique_addresses = set()
        
        for result in results:
            token = result['token_name']
            balance = result['balance']
            address = result['address']
            
            unique_addresses.add(address)
            
            if token not in token_counts:
                token_counts[token] = 0
                token_totals[token] = 0
            
            token_counts[token] += 1
            token_totals[token] += balance
        
        print(f"Total addresses with balances: {len(unique_addresses)}")
        print(f"Total balance entries found: {len(results)}")
        print()
        
        print("💰 Balances by token:")
        print("-" * 30)
        for token, count in sorted(token_counts.items()):
            total = token_totals[token]
            print(f"{token:8}: {count:3} addresses, Total: {total:.6f}")
        
        print("\n🔍 Top individual balances:")
        print("-" * 40)
        sorted_results = sorted(results, key=lambda x: x['balance'], reverse=True)
        for i, result in enumerate(sorted_results[:10]):
            print(f"{i+1:2}. {result['address'][:12]}... "
                  f"{result['token_name']:8} {result['balance']:.6f}")

# RPC endpoints
RPC_ENDPOINTS = {
    'llamarpc': 'https://eth.llamarpc.com',
    'ankr': 'https://rpc.ankr.com/eth',
    'cloudflare': 'https://cloudflare-eth.com',
    'infura': 'https://mainnet.infura.io/v3/YOUR_KEY_HERE',
    'alchemy': 'https://eth-mainnet.alchemyapi.io/v2/YOUR_KEY_HERE'
}

async def main():
    print("🔍 ETH BALANCE SCANNER")
    print("=" * 50)
    print("Scanning addresses for ETH balances only...")
    print("Any ETH balances > 0.0001 will be saved to tokens-found.txt")
    print()
    
    # Configuration
    input_file = "10000-accounts.txt"
    output_file = "tokens-found.txt"
    rpc_url = RPC_ENDPOINTS['llamarpc']
    batch_size = 50  # Increased batch size since we're only checking ETH
    
    # Initialize scanner
    async with TokenBalanceScanner(rpc_url, batch_size) as scanner:
        # Load private keys
        print(f"📂 Loading private keys from {input_file}...")
        private_keys = scanner.load_private_keys(input_file)
        
        if not private_keys:
            print(f"❌ No private keys found in {input_file}")
            print(f"Please create {input_file} with one private key per line")
            return
        
        print(f"✅ Loaded {len(private_keys)} private keys")
        print(f"🌐 Using RPC: {rpc_url}")
        print(f"🔍 Checking ETH + {len(scanner.common_tokens)} popular tokens")
        print()
        
        # Scan for balances
        start_time = time.time()
        results = await scanner.scan_all_accounts(private_keys)
        end_time = time.time()
        
        # Save results
        scanner.save_results_to_csv(results, output_file)
        
        # Print summary
        scanner.print_summary(results)
        
        print(f"\n⏱️  Time taken: {end_time - start_time:.2f} seconds")
        print(f"📈 Rate: {len(private_keys)/(end_time - start_time):.1f} addresses/second")
        
        if results:
            print(f"\n🎉 Found {len(results)} balance entries!")
            print(f"📄 Results saved to: {output_file}")
        else:
            print(f"\n😔 No balances found in any of the {len(private_keys)} addresses")

if __name__ == "__main__":
    # Check if required file exists
    try:
        with open("10000-accounts.txt", 'r') as f:
            pass
    except FileNotFoundError:
        print("❌ Error: 10000-accounts.txt not found")
        print("Please create this file with private keys")
        print("The file can contain any text - only private keys will be extracted")
        print("\nExample content:")
        print("Some text here")
        print("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
        print("More text")
        print("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
        print("Any other content...")
        exit(1)
    
    asyncio.run(main())
