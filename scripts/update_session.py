#!/usr/bin/env python3
"""
Telegram Session Token Updater
Создает новый session token для telegram-mcp (default profile: ikrasinsky)

📚 CODEBASE REFERENCES:
- heroes_platform/heroes_telegram_mcp/session_manager.py - универсальный модуль для создания сессий
- heroes_platform/heroes_telegram_mcp/scripts/connect_rick_coposlly_linkedinhero.py - пример для другого профиля
- credentials_registry package - registry-only credential API
- heroes_harness/credentials_registry.yaml :: service_profiles - единственный маппинг профилей

JTBD: Как пользователь, я хочу обновить telegram session token,
чтобы telegram-mcp работал с полной функциональностью.
"""

import asyncio
import sys
from pathlib import Path

# Add the heroes_platform directory to Python path
heroes_platform_path = Path(__file__).parent.parent.parent.parent
if str(heroes_platform_path) not in sys.path:
    sys.path.insert(0, str(heroes_platform_path))

from heroes_platform.heroes_telegram_mcp.session_manager import create_telegram_session  # type: ignore


async def create_new_session(profile: str = "ikrasinsky"):
    """Create a new Telegram session token for a registry-declared profile (default ikrasinsky)"""
    print(f"INFO: Starting Telegram session token update for profile {profile}...")

    success, _session_string, error = await create_telegram_session(profile)

    if success:
        print("SUCCESS: Session token created and saved to keychain (value not printed).")
        return True
    else:
        print(f"ERROR: {error}")
        return False


async def main():
    """Main function"""
    print("=== TELEGRAM SESSION TOKEN UPDATER ===")
    print("This script will create a new Telegram session token")
    print("and update it in the keychain.")
    print()

    profile = sys.argv[1] if len(sys.argv) > 1 else "ikrasinsky"
    success = await create_new_session(profile)

    if success:
        print()
        print("SUCCESS: Session token updated successfully!")
        print("INFO: You can now restart Cursor to use the new session.")
    else:
        print()
        print("ERROR: Failed to update session token.")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
