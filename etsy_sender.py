import asyncio
import random
import re
from asyncio import Lock, Queue
from typing import Any
from urllib.parse import urlparse

import aiofiles
import aiofiles.os
import aiohttp
from aiohttp import ClientSession, ClientError
from bs4 import BeautifulSoup
from loguru import logger
from nextcaptcha import NextCaptchaAPI

from datadome import DD_HEADERS, DD_DATA
from fingerprint import FingerprintEmulator
from utils import safe_get
from headers_templates import GET_REQUEST_HEADERS, JS_REQUEST_HEADERS, POST_REQUEST_HEADERS
from settings import Settings


class EtsySender:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.proxies: dict[str, int] = {proxy: 0 for proxy in settings.proxies}
        self.proxy_lock = Lock()
        self.workers: list[dict[str, Any]] = [
            {
                "account_id": idx + 1,
                "client": ClientSession(cookies=cookies, trust_env=True),
                "cookies": cookies,
                "cookies_filepath": filepath,
                "proxy": self._assign_proxy(),
                "datadome_proxy": self._assign_proxy(),
                "messages": 0,
                "last_message_time": 0.0,
                "lock": Lock(),
                "status": "free",  # free, in_process, done
                "datadome_cookie": "",
                "need_datadome": True,
                "fp": FingerprintEmulator(),
            }
            for idx, (filepath, cookies) in enumerate(settings.cookies.items())
        ]
        self.solver = NextCaptchaAPI(settings.nextcaptcha_api_key, open_log=False)
        self.sended_shops_count = 0
        self.send_log_lock = Lock()
        self.shops: Queue[str] = Queue()
        for shop in settings.shops:
            self.shops.put_nowait(shop)

        self.max_retries = 5
        self.timeout = 100
        self.use_pairs = bool(self.settings.second_message)
        self.pairs: list[tuple[dict, dict]] = []
        if self.use_pairs:
            workers_list = self.workers.copy()
            for i in range(0, len(workers_list) - 1, 2):
                w1, w2 = workers_list[i], workers_list[i + 1]
                self.pairs.append((w1, w2))
                logger.info(f"Initial pair: Account {w1['account_id']} - {w2['account_id']}")
            if len(workers_list) % 2 == 1:
                lone = workers_list[-1]
                lone["status"] = "free"
                logger.info(f"Lone account {lone['account_id']} added to free workers")

    def _assign_proxy(self) -> str | None:
        """Return a random proxy from the pool or None if pool is empty."""
        if not self.proxies:
            return None
        return random.choice(list(self.proxies.keys()))

    async def _update_proxy(self, worker: dict, success: bool, proxy_type: str = "proxy") -> None:
        """Update proxy failure counter and replace if necessary."""
        async with self.proxy_lock:
            proxy = worker[proxy_type]
            if proxy not in self.proxies:
                return
            if success:
                self.proxies[proxy] = 0
            else:
                self.proxies[proxy] += 1
                if self.proxies[proxy] >= 3:
                    del self.proxies[proxy]
                    worker[proxy_type] = self._assign_proxy()
                    logger.warning(
                        f"Worker {worker['account_id']}: Proxy {proxy} removed after 3 failures. "
                        f"New proxy: {worker[proxy_type]}"
                    )

    async def fetch(
        self,
        method: str,
        url: str,
        worker: dict,
        proxy_type: str = "proxy",
        dd_headers: dict = DD_HEADERS,
        dd_data: dict = DD_DATA,
        **kwargs,
    ) -> tuple[dict | str, int]:
        """Perform an HTTP request with retries, proxy rotation and Datadome handling."""
        for attempt in range(self.max_retries):
            if worker["status"] == "done":
                return {}, 500

            if not worker[proxy_type]:
                async with self.proxy_lock:
                    worker[proxy_type] = self._assign_proxy()
                if not worker[proxy_type]:
                    logger.error(f"Worker {worker['account_id']}: No proxies available")
                    return {}, 503

            if worker["need_datadome"]:
                await self._get_datadome_cookie(worker, dd_headers, dd_data)
            elif worker["datadome_cookie"]:
                worker["client"].cookie_jar.update_cookies({"datadome": worker["datadome_cookie"]})

            proxy = f"http://{worker[proxy_type]}"
            timeout = aiohttp.ClientTimeout(total=self.timeout, connect=30, sock_connect=30)

            try:
                async with worker["client"].request(
                    method=method, url=url, timeout=timeout, proxy=proxy, **kwargs
                ) as response:
                    status = response.status
                    content = await self._get_response(response)
                    if status in (200, 201, 202):
                        await self._update_proxy(worker, success=True, proxy_type=proxy_type)
                        return content, status
                    elif status == 401 and "etsy.com" in url:
                        logger.info(f"Worker {worker['account_id']}: Account banned (401)")
                        await self._remove_worker(worker)
                        return {}, 401
                    elif status == 429:
                        logger.warning(f"Worker {worker['account_id']}: Rate limited, sleeping 5s")
                        await asyncio.sleep(5)
                    elif status == 403:
                        logger.warning(
                            f"Worker {worker['account_id']}: 403 Forbidden, refreshing Datadome cookie "
                            f"(attempt {attempt + 1})"
                        )
                        worker["need_datadome"] = True
                        await asyncio.sleep(5)
                    elif status == 400 and isinstance(content, dict) and content.get("error") == "Invalid nonce":
                        return content, status
                    elif status == 404:
                        logger.error(f"Worker {worker['account_id']}: Page not found | {url}")
                        await asyncio.sleep(self.settings.long_hold)
                        return content, 404
                    elif status == 500 and isinstance(content, dict) and content.get("error") == "Server Error":
                        return content, 500
                    else:
                        logger.error(f"Worker {worker['account_id']}: Unexpected status {status} | {url}")
                        return content, status
            except (asyncio.TimeoutError, ClientError) as e:
                logger.warning(
                    f"Worker {worker['account_id']}: Request failed (attempt {attempt + 1}): {e} | {url}"
                )
                await self._update_proxy(worker, success=False, proxy_type=proxy_type)
                await asyncio.sleep(2**attempt)
            except Exception as e:
                logger.error(f"Worker {worker['account_id']}: Unexpected fetch error: {e} | {url}")
                return {}, 500

        logger.error(f"Worker {worker['account_id']}: Max retries exceeded | {method} {url}")
        return {}, 500

    @staticmethod
    async def _get_response(response: aiohttp.ClientResponse) -> dict | str:
        """Parse response body based on Content-Type."""
        try:
            content_type = response.headers.get("Content-Type", "").lower()
            if "application/json" in content_type:
                return await response.json()
            return await response.text()
        except Exception as e:
            logger.error(f"Failed to read response: {e}")
            return ""

    async def mainloop(self) -> None:
        """Main orchestration loop."""
        if not self.workers:
            logger.error("No accounts available")
            return

        logger.info(f"Starting in {'pair' if self.use_pairs else 'single'} mode")
        tasks = []
        if self.use_pairs:
            for w1, w2 in self.pairs:
                tasks.append(asyncio.create_task(self._process_pair(w1, w2)))
        else:
            for worker in self.workers:
                tasks.append(asyncio.create_task(self._process_worker(worker)))

        await asyncio.gather(*tasks, return_exceptions=True)
        await self._close()
        logger.info("All workers finished.")

    async def _close(self) -> None:
        """Close all client sessions."""
        for worker in self.workers:
            if not worker["client"].closed:
                await worker["client"].close()

    async def _process_pair(self, worker1: dict, worker2: dict) -> None:
        """Process shops using two linked accounts."""
        max_msgs = self.settings.max_messages_per_account
        while True:
            # Check limits
            async with worker1["lock"]:
                if worker1["messages"] >= max_msgs:
                    worker1["status"] = "done"
                    if not worker1["client"].closed:
                        await worker1["client"].close()
            async with worker2["lock"]:
                if worker2["messages"] >= max_msgs:
                    worker2["status"] = "done"
                    if not worker2["client"].closed:
                        await worker2["client"].close()

            if worker1["status"] == "done" and worker2["status"] == "done":
                break

            # Determine active worker (the one that will pick a shop)
            active = worker1 if worker1["status"] != "done" else None
            partner = worker2 if worker2["status"] != "done" else None
            if active is None and partner:
                active, partner = partner, None
            if active is None:
                break

            if not active["proxy"]:
                async with self.proxy_lock:
                    active["proxy"] = self._assign_proxy()
                if not active["proxy"]:
                    async with active["lock"]:
                        active["status"] = "done"
                        if not active["client"].closed:
                            await active["client"].close()
                    logger.error(f"Worker {active['account_id']}: No proxy, finishing")
                    break

            # Find a partner if none assigned
            if partner is None:
                for w in self.workers:
                    if w is active:
                        continue
                    async with w["lock"]:
                        if w["status"] == "free":
                            w["status"] = "in_process"
                            if not w["proxy"]:
                                async with self.proxy_lock:
                                    w["proxy"] = self._assign_proxy()
                            if not w["proxy"]:
                                logger.error(f"Worker {w['account_id']}: No proxy, skipping")
                                w["status"] = "free"
                                continue
                            partner = w
                            logger.info(f"Worker {active['account_id']} paired with {partner['account_id']}")
                            break
                if partner is None:
                    # Check if any other worker is still active
                    other_active = any(
                        w["status"] != "done" and w is not active for w in self.workers
                    )
                    if not other_active:
                        async with active["lock"]:
                            active["status"] = "done"
                            if not active["client"].closed:
                                await active["client"].close()
                        logger.info(f"Worker {active['account_id']}: No partners left")
                        break
                    await asyncio.sleep(0.5)
                    continue

            # Get next shop
            try:
                shop = self.shops.get_nowait()
            except asyncio.QueueEmpty:
                async with active["lock"]:
                    active["status"] = "done"
                    if not active["client"].closed:
                        await active["client"].close()
                if partner:
                    async with partner["lock"]:
                        if partner["messages"] < max_msgs:
                            partner["status"] = "free"
                logger.info(f"Worker {active['account_id']}: No more shops")
                break

            logger.info(f"Worker {active['account_id']}: Processing shop {shop}")
            success = await self._process_shop_pair(shop, active, partner)
            logger.info(f"Worker {active['account_id']}: Finished shop {shop}, success={success}")

            # Update shop list
            async with self.send_log_lock:
                if success:
                    try:
                        async with aiofiles.open(self.settings.shops_filepath, "r", encoding="utf-8") as f:
                            shops = await f.readlines()
                        shops = [s.strip() for s in shops if s.strip() != shop]
                        async with aiofiles.open(self.settings.shops_filepath, "w", encoding="utf-8") as f:
                            await f.write("\n".join(shops) + "\n")
                        self.sended_shops_count += 1
                        logger.success(
                            f"Pair {active['account_id']//2 + 1}: Sent {self.sended_shops_count} messages"
                        )
                    except Exception as e:
                        logger.error(f"Failed to update shop file: {e}")
                else:
                    try:
                        async with aiofiles.open("returned_shops.txt", "a", encoding="utf-8") as f:
                            await f.write(shop + "\n")
                    except Exception as e:
                        logger.error(f"Failed to write returned shop: {e}")

            if partner:
                async with partner["lock"]:
                    if partner["messages"] < max_msgs:
                        partner["status"] = "free"

    async def _process_worker(self, worker: dict) -> None:
        """Process shops with a single account."""
        max_msgs = self.settings.max_messages_per_account
        while worker["status"] != "done":
            async with worker["lock"]:
                if worker["messages"] >= max_msgs:
                    worker["status"] = "done"
                    if not worker["client"].closed:
                        await worker["client"].close()
                    logger.info(f"Worker {worker['account_id']}: Message limit reached")
                    break

                if not worker["proxy"]:
                    async with self.proxy_lock:
                        worker["proxy"] = self._assign_proxy()
                    if not worker["proxy"]:
                        worker["status"] = "done"
                        if not worker["client"].closed:
                            await worker["client"].close()
                        logger.error(f"Worker {worker['account_id']}: No proxy")
                        break

                worker["status"] = "in_process"

            try:
                shop = await self.shops.get()
            except asyncio.QueueEmpty:
                worker["status"] = "done"
                if not worker["client"].closed:
                    await worker["client"].close()
                logger.info(f"Worker {worker['account_id']}: Queue empty")
                break

            success = await self._process_shop_single(shop, worker)

            async with self.send_log_lock:
                if success:
                    try:
                        async with aiofiles.open(self.settings.shops_filepath, "r", encoding="utf-8") as f:
                            shops = await f.readlines()
                        shops = [s.strip() for s in shops if s.strip() != shop]
                        async with aiofiles.open(self.settings.shops_filepath, "w", encoding="utf-8") as f:
                            await f.write("\n".join(shops) + "\n")
                        self.sended_shops_count += 1
                        logger.success(
                            f"Worker {worker['account_id']}: Processed {shop} (total: {self.sended_shops_count})"
                        )
                        await asyncio.sleep(self.settings.hold)
                    except Exception as e:
                        logger.error(f"Failed to update shop file: {e}")
                else:
                    try:
                        async with aiofiles.open("returned_shops.txt", "a", encoding="utf-8") as f:
                            await f.write(shop + "\n")
                    except Exception as e:
                        logger.error(f"Failed to write returned shop: {e}")

            async with worker["lock"]:
                if worker["status"] != "done" and worker["messages"] < max_msgs:
                    worker["status"] = "free"

    async def _process_shop_pair(self, shop: str, worker1: dict, worker2: dict) -> bool:
        """Handle a shop with two workers: first sends initial message, second sends follow-up."""
        shop_url = f"https://www.etsy.com/shop/{shop}"
        try:
            first_template = self.settings.first_message.replace("SELLERPARSE", shop)
            second_template = self.settings.second_message.replace("SELLERPARSE", shop)

            # Parse shop for both workers
            shop_data1 = await self._parse_shop(shop_url, worker1)
            if not shop_data1:
                logger.error(f"Worker {worker1['account_id']}: Failed to parse shop | {shop_url}")
                return False
            shop_data2 = await self._parse_shop(shop_url, worker2)
            if not shop_data2:
                logger.error(f"Worker {worker2['account_id']}: Failed to parse shop | {shop_url}")
                return False

            # Replace LISTING placeholder
            listing_url = shop_data1.get("listing", "")
            listing_path = ""
            if listing_url:
                parts = listing_url.split("/")
                if len(parts) >= 4:
                    listing_path = "/".join(parts[3:])
            first_message = first_template.replace("LISTING", listing_path)
            second_message = second_template.replace("LISTING", listing_path)

            shop_data1["from_url"] = urlparse(shop_url).path
            shop_data1["url"] = shop_url + "/"
            shop_data2["from_url"] = urlparse(shop_url).path
            shop_data2["url"] = shop_url + "/"

            # Solve reCAPTCHA concurrently
            recaptcha_task1 = asyncio.create_task(
                self._solve_recaptcha(shop_data1["page_guid"], shop_url, worker1)
            )
            recaptcha_task2 = asyncio.create_task(
                self._solve_recaptcha(shop_data2["page_guid"], shop_url, worker2)
            )
            results = await asyncio.gather(recaptcha_task1, recaptcha_task2, return_exceptions=True)
            recaptcha1, recaptcha2 = results[0], results[1]

            if isinstance(recaptcha1, Exception) or not recaptcha1:
                logger.error(f"Worker {worker1['account_id']}: reCAPTCHA failed")
                return False
            if isinstance(recaptcha2, Exception) or not recaptcha2:
                logger.error(f"Worker {worker2['account_id']}: reCAPTCHA failed")
                return False

            shop_data1["recaptcha_data"] = recaptcha1
            shop_data2["recaptcha_data"] = recaptcha2

            # Send messages with retries
            max_attempts = 5
            first_chat_created = False
            second_chat_created = False
            conversation_id = None

            for attempt in range(1, max_attempts + 1):
                logger.debug(
                    f"Pair {worker1['account_id']}-{worker2['account_id']}: Attempt {attempt}/{max_attempts} for {shop_url}"
                )

                # First worker sends initial message(s)
                if not first_chat_created:
                    async with worker1["lock"]:
                        now = asyncio.get_event_loop().time()
                        time_since = now - worker1["last_message_time"]
                        hold = random.uniform(0, 1.0) + self.settings.hold
                        if time_since < hold:
                            await asyncio.sleep(hold - time_since)
                        worker1["last_message_time"] = now

                        messages = first_message.split("NEXTMSG") if "NEXTMSG" in first_message else [first_message]
                        success = True
                        last_msg_data = None
                        for msg in messages:
                            msg = msg.strip()
                            if not msg:
                                continue
                            msg_data, status = await self._send_message(msg, shop_data1, worker1)
                            if status in (200, 201) and safe_get(msg_data, "create_date"):
                                logger.info(f"Worker {worker1['account_id']}: Message sent")
                                last_msg_data = msg_data
                            elif status == 400 and isinstance(msg_data, dict) and msg_data.get("error") == "Invalid nonce":
                                logger.info(f"Worker {worker1['account_id']}: Invalid nonce, reparsing")
                                new_data = await self._parse_shop(shop_url, worker1)
                                if not new_data:
                                    return False
                                shop_data1.update(new_data)
                                shop_data1["recaptcha_data"] = await self._solve_recaptcha(
                                    shop_data1["page_guid"], shop_url, worker1
                                )
                                if not shop_data1["recaptcha_data"]:
                                    return False
                                success = False
                                break
                            elif status in (200, 500) and not msg_data:
                                worker1["status"] = "done"
                                logger.error(f"Worker {worker1['account_id']}: Likely banned")
                                await self._remove_worker(worker1)
                                return False
                            elif status == 404 and "invalid id value" in safe_get(msg_data, "error", ""):
                                logger.warning(f"Worker {worker1['account_id']}: 404, refreshing reCAPTCHA")
                                shop_data1["recaptcha_data"] = await self._solve_recaptcha(
                                    shop_data1["page_guid"], shop_url, worker1
                                )
                                if not shop_data1["recaptcha_data"]:
                                    return False
                                success = False
                                break
                            else:
                                logger.error(f"Worker {worker1['account_id']}: Send failed (status {status})")
                                return False

                        if success and last_msg_data:
                            first_chat_created = True
                            conversation_id = safe_get(last_msg_data, "conversation_id", "")
                            worker1["messages"] += 1
                            logger.debug(f"Worker {worker1['account_id']}: Messages count = {worker1['messages']}")
                        else:
                            continue

                # Second worker sends follow-up message(s)
                if first_chat_created and not second_chat_created:
                    async with worker2["lock"]:
                        now = asyncio.get_event_loop().time()
                        time_since = now - worker2["last_message_time"]
                        hold = random.uniform(0, 1.0) + self.settings.hold
                        if time_since < hold:
                            await asyncio.sleep(hold - time_since)
                        worker2["last_message_time"] = now

                        # Replace CONV placeholder with actual conversation URL
                        conv_url = f"https://www.etsy.com/conversations/{conversation_id}" if conversation_id else ""
                        second_msg_with_conv = second_message.replace("CONV", conv_url)
                        messages = second_msg_with_conv.split("NEXTMSG") if "NEXTMSG" in second_msg_with_conv else [second_msg_with_conv]

                        success = True
                        for msg in messages:
                            msg = msg.strip()
                            if not msg:
                                continue
                            msg_data, status = await self._send_message(msg, shop_data2, worker2)
                            if status in (200, 201) and safe_get(msg_data, "create_date"):
                                logger.info(f"Worker {worker2['account_id']}: Follow-up sent")
                            elif status == 400 and isinstance(msg_data, dict) and msg_data.get("error") == "Invalid nonce":
                                logger.info(f"Worker {worker2['account_id']}: Invalid nonce, reparsing")
                                new_data = await self._parse_shop(shop_url, worker2)
                                if not new_data:
                                    return False
                                shop_data2.update(new_data)
                                shop_data2["recaptcha_data"] = await self._solve_recaptcha(
                                    shop_data2["page_guid"], shop_url, worker2
                                )
                                if not shop_data2["recaptcha_data"]:
                                    return False
                                success = False
                                break
                            elif status in (200, 500) and not msg_data:
                                worker2["status"] = "done"
                                logger.error(f"Worker {worker2['account_id']}: Likely banned")
                                await self._remove_worker(worker2)
                                return False
                            elif status == 404 and "invalid id value" in safe_get(msg_data, "error", ""):
                                logger.warning(f"Worker {worker2['account_id']}: 404, refreshing reCAPTCHA")
                                shop_data2["recaptcha_data"] = await self._solve_recaptcha(
                                    shop_data2["page_guid"], shop_url, worker2
                                )
                                if not shop_data2["recaptcha_data"]:
                                    return False
                                success = False
                                break
                            else:
                                logger.error(f"Worker {worker2['account_id']}: Send failed (status {status})")
                                return False

                        if success:
                            second_chat_created = True
                            worker2["messages"] += 1
                            logger.debug(f"Worker {worker2['account_id']}: Messages count = {worker2['messages']}")
                        else:
                            continue

                if first_chat_created and second_chat_created:
                    return True

            logger.error(f"Pair {worker1['account_id']}-{worker2['account_id']}: Max attempts exceeded for {shop_url}")
            return False

        except Exception as e:
            logger.error(f"Pair {worker1['account_id']}-{worker2['account_id']}: Exception in process_shop_pair: {e}")
            return False

    async def _process_shop_single(self, shop: str, worker: dict) -> bool:
        """Handle a shop with a single account (no second message)."""
        shop_url = f"https://www.etsy.com/shop/{shop}"
        try:
            first_template = self.settings.first_message.replace("SELLERPARSE", shop)

            shop_data = await self._parse_shop(shop_url, worker)
            if not shop_data:
                logger.error(f"Worker {worker['account_id']}: Failed to parse shop | {shop_url}")
                return False

            listing_url = shop_data.get("listing", "")
            listing_path = ""
            if listing_url:
                parts = listing_url.split("/")
                if len(parts) >= 4:
                    listing_path = "/".join(parts[3:])
            first_message = first_template.replace("LISTING", listing_path)

            shop_data["from_url"] = urlparse(shop_url).path
            shop_data["url"] = shop_url + "/"

            recaptcha_data = await self._solve_recaptcha(shop_data["page_guid"], shop_url, worker)
            if not recaptcha_data:
                logger.error(f"Worker {worker['account_id']}: reCAPTCHA failed")
                return False
            shop_data["recaptcha_data"] = recaptcha_data

            messages = first_message.split("NEXTMSG") if "NEXTMSG" in first_message else [first_message]
            max_attempts = 5
            chat_created = False

            for attempt in range(1, max_attempts + 1):
                logger.debug(f"Worker {worker['account_id']}: Attempt {attempt}/{max_attempts} for {shop_url}")

                async with worker["lock"]:
                    success = True
                    last_msg_data = None
                    for msg in messages:
                        msg = msg.strip()
                        if not msg:
                            continue
                        msg_data, status = await self._send_message(msg, shop_data, worker)
                        if status in (200, 201) and safe_get(msg_data, "create_date"):
                            logger.info(f"Worker {worker['account_id']}: Message sent")
                            last_msg_data = msg_data
                        elif status == 400 and isinstance(msg_data, dict) and msg_data.get("error") == "Invalid nonce":
                            logger.info(f"Worker {worker['account_id']}: Invalid nonce, reparsing")
                            new_data = await self._parse_shop(shop_url, worker)
                            if not new_data:
                                return False
                            shop_data.update(new_data)
                            shop_data["recaptcha_data"] = await self._solve_recaptcha(
                                shop_data["page_guid"], shop_url, worker
                            )
                            if not shop_data["recaptcha_data"]:
                                return False
                            success = False
                            break
                        elif status in (200, 500) and not msg_data:
                            worker["status"] = "done"
                            logger.error(f"Worker {worker['account_id']}: Likely banned")
                            await self._remove_worker(worker)
                            return False
                        elif status == 404 and "invalid id value" in safe_get(msg_data, "error", ""):
                            logger.warning(f"Worker {worker['account_id']}: 404, refreshing reCAPTCHA")
                            shop_data["recaptcha_data"] = await self._solve_recaptcha(
                                shop_data["page_guid"], shop_url, worker
                            )
                            if not shop_data["recaptcha_data"]:
                                return False
                            success = False
                            break
                        else:
                            logger.error(f"Worker {worker['account_id']}: Send failed (status {status})")
                            return False

                    if success and last_msg_data:
                        chat_created = True
                        worker["messages"] += 1
                        logger.debug(f"Worker {worker['account_id']}: Messages count = {worker['messages']}")
                        conv_id = safe_get(last_msg_data, "conversation_id")
                        if conv_id:
                            deleted = await self._delete_conversation(conv_id, worker)
                            return deleted
                        else:
                            logger.error(f"Worker {worker['account_id']}: Missing conversation_id, cannot delete")
                            return False
                    else:
                        continue

            logger.error(f"Worker {worker['account_id']}: Max attempts exceeded for {shop_url}")
            return False

        except Exception as e:
            logger.error(f"Worker {worker['account_id']}: Exception in process_shop_single: {e}")
            return False

    async def _delete_conversation(self, conversation_id: str, worker: dict) -> bool:
        """Mark a conversation as deleted."""
        tokens = await self._get_inbox_page_tokens(worker)
        if not tokens:
            return False
        csrf_token, page_guid = tokens

        url = "https://www.etsy.com/api/v3/ajax/member/conversations/change-tags"
        data = {
            "conversation_ids": [conversation_id],
            "addTags": ["system_tag.deleted"],
            "removeTags": ["system_tag.sent"],
        }
        headers = worker["fp"].generate_headers(POST_REQUEST_HEADERS)
        headers["X-Csrf-Token"] = csrf_token
        headers["X-Page-Guid"] = page_guid
        headers["Referer"] = "https://www.etsy.com/messages/sent"

        resp, status = await self.fetch("POST", url, worker, headers=headers, json=data)
        if isinstance(resp, dict) and resp.get("error") == "Server Error" and status == 500:
            logger.info(f"Worker {worker['account_id']}: Conversation deleted")
            return True
        else:
            logger.error(f"Worker {worker['account_id']}: Deletion failed: {resp} (status {status})")
            return False

    async def _get_inbox_page_tokens(self, worker: dict) -> tuple[str, str] | None:
        """Extract CSRF token and page_guid from the inbox page."""
        worker["need_datadome"] = True
        url = "https://www.etsy.com/messages?ref=hdr_user_menu-messages"
        headers = worker["fp"].generate_headers(GET_REQUEST_HEADERS)
        headers["Referer"] = "https://www.etsy.com/"

        dd_headers = worker["fp"].generate_headers(JS_REQUEST_HEADERS)
        dd_headers["Referer"] = url
        dd_data = DD_DATA.copy()
        dd_data["request"] = "%2Fmessages%3Fref%3Dhdr_user_menu-messages"
        dd_data["Referer"] = "https%3A%2F%2Fwww.etsy.com%2Fmessages%3Fref%3Dhdr_user_menu-messages"

        html_text, status = await self.fetch("GET", url, worker, dd_data=dd_data, dd_headers=dd_headers, headers=headers)
        if status != 200 or not html_text:
            logger.error(f"Worker {worker['account_id']}: Failed to load inbox page")
            return None

        csrf_match = re.search(r'<meta name="csrf_nonce" content="([^"]+)"', html_text)
        guid_match = re.search(r'"page_guid":"([^"]+)"', html_text)
        if not csrf_match or not guid_match:
            logger.error(f"Worker {worker['account_id']}: Could not parse inbox tokens")
            return None

        return csrf_match.group(1), guid_match.group(1)

    async def _parse_shop(self, shop_url: str, worker: dict) -> dict:
        """Extract necessary tokens and data from a shop page."""
        try:
            headers = worker["fp"].generate_headers(GET_REQUEST_HEADERS)
            shop_html, status = await self.fetch("GET", shop_url, worker, headers=headers)
            if status != 200 or not shop_html:
                logger.error(f"Worker {worker['account_id']}: Failed to load shop | {shop_url} (status {status})")
                return {}

            soup = BeautifulSoup(shop_html, "lxml")
            id_input = soup.find("input", class_="id")
            if not id_input or not id_input.has_attr("value"):
                logger.error(f"Worker {worker['account_id']}: recipient_id not found | {shop_url}")
                return {}
            recipient_id = id_input["value"]

            # Extract tokens with regex
            referring_match = re.search(r'referring_id=([^&"]+)', shop_html)
            csrf_match = re.search(r'"csrf_nonce":"([^"]+)"', shop_html)
            guid_match = re.search(r'"page_guid":"([^"]+)"', shop_html)
            if not referring_match or not csrf_match or not guid_match:
                logger.error(f"Worker {worker['account_id']}: Failed to extract tokens | {shop_url}")
                return {}

            referring_id = referring_match.group(1)
            csrf_token = csrf_match.group(1)
            page_guid = guid_match.group(1)

            avatar_elem = soup.find("img", class_="shop-icon-external")
            avatar = avatar_elem.get("src", "") if avatar_elem else ""

            listing_elem = soup.find("a", class_="listing-link")
            listing = listing_elem.get("href", "") if listing_elem else ""

            return {
                "csrf_token": csrf_token,
                "page_guid": page_guid,
                "recipient_id": recipient_id,
                "referring_id": referring_id,
                "avatar": avatar,
                "shop_url": shop_url + "/",
                "listing": listing,
            }
        except Exception as e:
            logger.error(f"Worker {worker['account_id']}: Exception in parse_shop | {shop_url}: {e}")
            return {}

    async def _solve_recaptcha(self, page_guid: str, url: str, worker: dict) -> dict | None:
        """Obtain reCAPTCHA data and solve if needed."""
        try:
            recaptcha_url = "https://www.etsy.com/api/v3/ajax/member/conversations/recaptcha-data"
            headers = worker["fp"].generate_headers(GET_REQUEST_HEADERS)
            headers["Referer"] = "https://www.etsy.com/"
            data, status = await self.fetch("GET", recaptcha_url, worker, headers=headers)
            if status != 200 or not data or "site_key" not in data:
                logger.error(f"Worker {worker['account_id']}: Failed to get reCAPTCHA data")
                return None

            site_key = data.get("site_key")
            g_response = ""
            if data.get("needs_captcha"):
                for attempt in range(1, 6):
                    result = self.solver.recaptchav2(website_url="https://www.etsy.com/", website_key=site_key)
                    if result.get("status") == "ready":
                        g_response = safe_get(result, "solution", "gRecaptchaResponse", default="")
                        logger.info(f"Worker {worker['account_id']}: reCAPTCHA solved")
                        break
                    logger.warning(f"Worker {worker['account_id']}: reCAPTCHA solving attempt {attempt} failed")

            data["g-recaptcha-response"] = g_response
            return data
        except Exception as e:
            logger.error(f"Worker {worker['account_id']}: Exception in solve_recaptcha: {e}")
            return None

    async def _send_message(self, message: str, shop_data: dict, worker: dict) -> tuple[dict, int]:
        """Send a message to a shop."""
        try:
            url = "https://www.etsy.com/api/v3/ajax/member/conversations/chat"
            headers = worker["fp"].generate_headers(POST_REQUEST_HEADERS)
            headers["Referer"] = shop_data["url"]
            headers["X-Csrf-Token"] = shop_data["csrf_token"]
            headers["X-Page-Guid"] = shop_data["page_guid"]

            payload = {
                "api_context": "chatui",
                "attachments": "{}",
                "captcha_code": safe_get(shop_data, "recaptcha_data", "id", default=""),
                "from_url": shop_data.get("from_url", ""),
                "g-recaptcha-response": safe_get(shop_data, "recaptcha_data", "g-recaptcha-response", default=""),
                "has_existing_transactions": False,
                "is_new_device": False,
                "message": message,
                "recipient_id": shop_data.get("recipient_id", ""),
                "referring_id": shop_data.get("referring_id", ""),
                "referring_type": "shop",
                "subject": "",
            }
            return await self.fetch("POST", url, worker, json=payload, headers=headers)
        except Exception as e:
            logger.error(f"Worker {worker['account_id']}: Exception in send_message: {e}")
            return {}, 500

    async def _get_datadome_cookie(
        self, worker: dict, dd_headers: dict = DD_HEADERS, dd_data: dict = DD_DATA
    ) -> str:
        """Fetch Datadome cookie."""
        url = "https://www.etsy.com/include/tags.js"
        worker["need_datadome"] = False
        response, status = await self.fetch(
            method="POST",
            url=url,
            worker=worker,
            headers=dd_headers,
            data=dd_data,
            proxy_type="datadome_proxy",
        )
        if response and isinstance(response, dict):
            cookie = response.get("cookie", "")
            match = re.search(r"datadome=([^;]+)", cookie)
            if match:
                cookie_value = match.group(1)
                worker["datadome_cookie"] = cookie_value
                worker["client"].cookie_jar.update_cookies({"datadome": cookie_value})
                return cookie_value
        return ""

    async def _remove_worker(self, worker: dict, archive: bool = False) -> None:
        """Remove or archive the cookie file of a banned account."""
        filepath = worker["cookies_filepath"]
        worker["status"] = "done"
        try:
            if not await aiofiles.os.path.exists(filepath):
                return
            if archive:
                archive_dir = "archive"
                await aiofiles.os.makedirs(archive_dir, exist_ok=True)
                archive_path = f"{archive_dir}/{filepath.split('/')[-1]}"
                await aiofiles.os.rename(filepath, archive_path)
                logger.info(f"Worker {worker['account_id']}: Cookie archived to {archive_path}")
            else:
                await aiofiles.os.remove(filepath)
                logger.info(f"Worker {worker['account_id']}: Cookie file deleted")
        except Exception as e:
            logger.error(f"Worker {worker['account_id']}: Failed to remove cookie file: {e}")
