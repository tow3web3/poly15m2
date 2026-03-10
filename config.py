"""
Config loader for Obly Trader
Loads credentials from .secrets/polymarket.env
"""
import os
from pathlib import Path
from dotenv import load_dotenv

# Load secrets
SECRETS_PATH = Path(__file__).parent.parent / '.secrets' / 'polymarket.env'
load_dotenv(SECRETS_PATH)

# Export wallet address
WALLET = os.getenv('WALLET_ADDRESS')
PRIVATE_KEY = os.getenv('PRIVATE_KEY')
CHAIN_ID = int(os.getenv('CHAIN_ID', '137'))  # Polygon mainnet

# CLOB API credentials
CLOB_API_KEY = os.getenv('CLOB_API_KEY')
CLOB_API_SECRET = os.getenv('CLOB_API_SECRET')
CLOB_PASSPHRASE = os.getenv('CLOB_PASSPHRASE')

def get_clob_client():
    """Create and return a configured CLOB client"""
    from py_clob_client.client import ClobClient
    from py_clob_client.clob_types import ApiCreds
    
    client = ClobClient(
        host="https://clob.polymarket.com",
        key=PRIVATE_KEY,
        chain_id=CHAIN_ID,
        creds=ApiCreds(
            api_key=CLOB_API_KEY,
            api_secret=CLOB_API_SECRET,
            api_passphrase=CLOB_PASSPHRASE
        )
    )
    return client

# Validate on import
if not WALLET or not PRIVATE_KEY:
    raise ValueError(f"Missing credentials! Check {SECRETS_PATH}")
