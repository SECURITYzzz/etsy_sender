import os
from dataclasses import dataclass
from json import JSONDecodeError
import json

from utils import create_resource_in_executable_dir


@dataclass
class Settings:
    proxies: list[str]
    cookies: dict[str, dict[str, str]]
    shops: list[str]
    max_messages_per_account: int
    hold: float
    long_hold: float
    nextcaptcha_api_key: str
    first_message: str
    second_message: str
    shops_filepath: str


def get_settings(config_folder: str) -> Settings:
    # Paths
    cookies_folder = os.path.join(config_folder, "cookies")
    proxies_file = os.path.join(config_folder, "proxies.txt")
    shops_file = os.path.join(config_folder, "shops.txt")
    settings_file = os.path.join(config_folder, "settings.txt")
    first_message_file = os.path.join(config_folder, "first_message.txt")
    second_message_file = os.path.join(config_folder, "second_message.txt")

    # Create resource files if they don't exist
    create_resource_in_executable_dir(cookies_folder, is_folder=True)
    create_resource_in_executable_dir(proxies_file)
    shops_filepath = create_resource_in_executable_dir(shops_file)
    create_resource_in_executable_dir(settings_file)
    create_resource_in_executable_dir(first_message_file)
    create_resource_in_executable_dir(second_message_file)

    # Read proxies
    with open(proxies_file, 'r', encoding='utf-8') as f:
        proxies = [line.strip() for line in f if line.strip()]

    # Read shops (handle both "Seller: " prefix and plain names)
    with open(shops_file, 'r', encoding='utf-8') as f:
        lines = f.readlines()
        shops = []
        for line in lines:
            line = line.strip()
            if not line:
                continue
            if line.startswith("Продавец: "):
                shops.append(line[len("Продавец: "):].strip())
            else:
                shops.append(line)

    # Parse cookies from JSON or Netscape format
    cookies: dict[str, dict[str, str]] = {}
    for filename in os.listdir(cookies_folder):
        if filename.endswith(('.txt', '.json')):
            filepath = os.path.join(cookies_folder, filename)
            with open(filepath, 'r', encoding='utf-8') as f:
                cookie_str = f.read().strip()
                try:
                    cookie_json = json.loads(cookie_str)
                    cookie_dict = {c['name']: c['value'] for c in cookie_json if 'name' in c and 'value' in c}
                except JSONDecodeError:
                    # Fallback for Netscape format
                    cookie_dict = {}
                    for part in cookie_str.split(';'):
                        if '=' in part:
                            k, v = part.split('=', 1)
                            cookie_dict[k.strip()] = v.strip()
                # Remove suspicious keys containing brackets
                bad_keys = [k for k, v in cookie_dict.items() if '[' in k + v or ']' in k + v]
                for k in bad_keys:
                    del cookie_dict[k]
                cookies[filepath] = cookie_dict

    # Default settings
    default_settings = {
        "hold": 2.0,
        "long_hold": 60.0,
        "max_messages_per_account": 10,
        "nextcaptcha_api_key": "",
        "shorter_tly_api_key": "",
        "shorter_vgd_api_key": ""
    }

    # Read and update from settings.txt
    if os.path.exists(settings_file):
        with open(settings_file, 'r', encoding='utf-8') as f:
            for line in f:
                if '=' in line:
                    key, value = line.strip().split('=', 1)
                    if key in default_settings:
                        try:
                            if key == "hold" or key == "long_hold":
                                default_settings[key] = float(value)
                            elif key == "max_messages_per_account":
                                default_settings[key] = int(value)
                            else:
                                default_settings[key] = value
                        except ValueError:
                            # Keep default if conversion fails
                            pass

    # Save normalized settings back to file
    with open(settings_file, 'w', encoding='utf-8') as f:
        for k, v in default_settings.items():
            f.write(f"{k}={v}\n")

    # Read messages
    first_message = ""
    if os.path.exists(first_message_file):
        with open(first_message_file, 'r', encoding='utf-8') as f:
            first_message = f.read().strip()

    second_message = ""
    if os.path.exists(second_message_file):
        with open(second_message_file, 'r', encoding='utf-8') as f:
            second_message = f.read().strip()

    return Settings(
        proxies=proxies,
        cookies=cookies,
        shops=shops,
        max_messages_per_account=default_settings["max_messages_per_account"],
        hold=default_settings["hold"],
        long_hold=default_settings["long_hold"],
        nextcaptcha_api_key=default_settings["nextcaptcha_api_key"],
        first_message=first_message,
        second_message=second_message,
        shops_filepath=shops_filepath,
    )
