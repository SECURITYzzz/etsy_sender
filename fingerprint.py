import random
from typing import Any

from browserforge.fingerprints import Screen, FingerprintGenerator
from loguru import logger


class FingerprintEmulator:
    def __init__(self, locale: str = "en-GB") -> None:
        try:
            self.screen = Screen(min_width=1280, max_width=2560, min_height=720, max_height=1440)
            self.generator = FingerprintGenerator(
                browser="chrome",
                os="windows",
                device="desktop",
                locale=locale,
                screen=self.screen,
                http_version=2,
                strict=True,
                mock_webrtc=True,
            )
            self.fingerprint = self.generator.generate()
            ect = random.choice(["4g", "3g"])
            self.fingerprint.headers['ect'] = ect
            self.fingerprint.headers['Ect'] = ect
        except Exception as e:
            logger.error(f"Failed to initialize FingerprintEmulator: {e}")
            raise

    def generate_headers(self, headers_form: dict[str, str]) -> dict[str, str]:
        """
        Merge the provided headers with the generated fingerprint headers.
        Also adds dynamic network info (Downlink, Rtt).
        """
        headers = self.fingerprint.headers.copy()
        downlink = str(round(random.uniform(1.0, 10.0), 2))
        rtt = str(random.randint(50, 300))
        headers['Downlink'] = downlink
        headers['downlink'] = downlink
        headers['Rtt'] = rtt
        headers['rtt'] = rtt

        # Remove cookie header from template to avoid conflict
        for key in ['Cookie', 'cookie']:
            if key in headers_form:
                del headers_form[key]

        # Override template headers with fingerprint ones
        for key, value in headers_form.items():
            if key in headers:
                headers_form[key] = headers[key]

        return headers_form
