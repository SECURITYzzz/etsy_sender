import os
import sys
from typing import Any


def get_executable_dir() -> str:
    """Return the directory of the executable or script."""
    if getattr(sys, 'frozen', False):
        return os.path.dirname(sys.executable)
    return os.path.dirname(os.path.abspath(__file__))


def create_resource_in_executable_dir(resource_path: str, is_folder: bool = False) -> str:
    """
    Ensure the given relative path exists in the executable's directory.
    Creates missing directories and empty files as needed.
    Returns the absolute path.
    """
    executable_dir = get_executable_dir()
    parts = os.path.normpath(resource_path).split(os.sep)

    current_path = executable_dir
    for folder in parts[:-1]:
        current_path = os.path.join(current_path, folder)
        os.makedirs(current_path, exist_ok=True)

    final_path = os.path.join(current_path, parts[-1])
    if not os.path.exists(final_path):
        if is_folder:
            os.makedirs(final_path, exist_ok=True)
        else:
            open(final_path, 'w', encoding='utf-8').close()

    return final_path


def safe_get(data: Any, *keys: str | int, default: Any = None) -> Any:
    """
    Safely traverse a nested structure (dict/list/tuple) using the given keys.
    Returns default if any key is missing or data is not indexable.
    """
    try:
        for key in keys:
            if isinstance(data, (dict, list, tuple)):
                data = data[key]
            else:
                return default
        return data
    except (KeyError, IndexError, TypeError):
        return default