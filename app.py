import asyncio
import json
import os
import re
import random
import subprocess
import time
import uuid
import logging
import gc
import hashlib
from collections import OrderedDict
from typing import Optional, Dict, List
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

def _clean_zombie_browsers():
    """Aggressively terminate orphaned browser processes and flush temp profiles."""
    try:
        subprocess.run(["pkill", "-9", "-f", "camoufox"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
        subprocess.run(["killall", "-9", "camoufox-bin"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
        subprocess.run("rm -rf /tmp/playwright_firefoxdev_profile-* /tmp/playwright-artifacts-*", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
    except Exception:
        pass
    gc.collect()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [DeepSeekAPI] %(message)s"
)
logger = logging.getLogger("DeepSeekAPI")

COOKIES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cookies")
RESOLUTIONS = [
    (1920, 1080),
    (1366, 768),
    (1440, 900),
    (1536, 864),
    (1600, 900),
    (1280, 800)
]

FIREFOX_USER_PREFS = {
    "network.trr.mode": 2,
    "network.trr.uri": "https://cloudflare-dns.com/dns-query",
    "media.peerconnection.ice.default_address_only": True,
    "media.peerconnection.enabled": True,
}

RATE_LIMIT_PHRASES = [
    "rate limit", "too many requests", "busy", "server is busy",
    "try again later", "please wait", "frequent", "limit reached",
    "error occurred", "temporary", "unauthorized", "login required"
]

# Scaled concurrency: 5 parallel browser instances for 50 shop clients
MAX_CONCURRENT_BROWSERS = 5
BROWSER_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_BROWSERS)

class ResponseCache:
    """In-memory LRU Cache with TTL to instantly respond to identical queries (0ms latency)"""
    def __init__(self, max_size: int = 500, ttl_seconds: float = 7200.0):
        self.max_size = max_size
        self.ttl = ttl_seconds
        self.cache: OrderedDict[str, tuple[float, str]] = OrderedDict()
        self.lock = asyncio.Lock()

    async def get(self, key: str) -> Optional[str]:
        async with self.lock:
            if key not in self.cache:
                return None
            ts, val = self.cache[key]
            if time.time() - ts > self.ttl:
                del self.cache[key]
                return None
            self.cache.move_to_end(key)
            return val

    async def set(self, key: str, val: str):
        if not val or len(val.strip()) == 0:
            return
        async with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
            self.cache[key] = (time.time(), val)
            if len(self.cache) > self.max_size:
                self.cache.popitem(last=False)

response_cache = ResponseCache(max_size=500, ttl_seconds=7200.0)

class AccountPool:
    """Intelligent Account Pool with fair round-robin, rate-limit protection, and cooldown management"""
    def __init__(self, cookies_dir: str):
        self.cookies_dir = cookies_dir
        self.accounts: List[int] = []
        self.cooldowns: Dict[int, float] = {}
        self.hourly_usage: Dict[int, List[float]] = {}
        self.last_used: Dict[int, float] = {}
        self.in_use: set[int] = set()
        self.lock = asyncio.Lock()
        self.has_free_account = asyncio.Event()
        self.reload_accounts()

    def reload_accounts(self):
        found = []
        if os.path.exists(self.cookies_dir):
            for fname in os.listdir(self.cookies_dir):
                match = re.match(r"^cookie_(\d+)\.json$", fname)
                if match:
                    found.append(int(match.group(1)))
        
        found = sorted(list(set(found)))
        self.accounts = found
        for acc in found:
            self.hourly_usage.setdefault(acc, [])
            self.last_used.setdefault(acc, 0.0)
            
        self.has_free_account.set()
        logger.info(f"[✅] Account Pool initialized with {len(found)} accounts: {found}")

    @property
    def total_count(self) -> int:
        return len(self.accounts)

    async def acquire(self, is_high_priority: bool = False, timeout_seconds: float = 60.0) -> int:
        if not self.accounts:
            raise RuntimeError("Hich cookie-i dar pooshe peyda nashod!")

        deadline = time.time() + timeout_seconds

        while time.time() < deadline:
            async with self.lock:
                now = time.time()

                # Clean up expired cooldowns
                expired = [k for k, v in self.cooldowns.items() if now >= v]
                for k in expired:
                    del self.cooldowns[k]

                # Clean up hourly usage older than 3600s
                for acc in self.accounts:
                    self.hourly_usage[acc] = [t for t in self.hourly_usage.get(acc, []) if now - t < 3600]

                # Find candidates not currently running and not in cooldown
                available = [
                    a for a in self.accounts
                    if a not in self.in_use and a not in self.cooldowns
                ]

                if available:
                    # Prefer accounts with under 15 requests in the last hour
                    safe_candidates = [
                        a for a in available
                        if len(self.hourly_usage.get(a, [])) < 15
                    ]
                    candidates = safe_candidates if safe_candidates else available

                    # Pick the least recently used candidate for uniform distribution
                    chosen = min(candidates, key=lambda a: self.last_used.get(a, 0.0))
                    self.in_use.add(chosen)
                    self.last_used[chosen] = now
                    return chosen

                self.has_free_account.clear()

            # Wait briefly for an account to become free
            try:
                wait_time = min(1.5, max(0.2, deadline - time.time()))
                await asyncio.wait_for(self.has_free_account.wait(), timeout=wait_time)
            except asyncio.TimeoutError:
                pass

        raise TimeoutError("Tamame account-haye DeepSeek mashghool ya dar cooldown hastand. Lotfan mojadad talash konid.")

    async def release(self, account_index: int, put_on_cooldown_hours: float = 0.0, was_successful: bool = True):
        async with self.lock:
            now = time.time()
            if account_index in self.in_use:
                self.in_use.remove(account_index)

            if was_successful:
                self.hourly_usage.setdefault(account_index, []).append(now)

            if put_on_cooldown_hours > 0:
                cd_until = now + (put_on_cooldown_hours * 3600)
                self.cooldowns[account_index] = cd_until
                logger.warning(f"[⏳] Account {account_index} raft to cooldown ta {put_on_cooldown_hours*60:.0f} daghighie digar.")

            self.has_free_account.set()

account_pool: Optional[AccountPool] = None

async def get_deepseek_message_count(page) -> int:
    try:
        return await page.evaluate('''() => {
            const allMd = Array.from(document.querySelectorAll('.ds-markdown, .prose, .markdown-body'));
            return allMd.filter(m => !m.closest('.ds-think-content, [class*="think"], [class*="thought"], details')).length;
        }''')
    except Exception:
        return 0

async def wait_for_deepseek_generation(page, prev_message_count: int, timeout_seconds: int = 300) -> str:
    logger.info(f"[⏳] Sabr baraye payane generation (prev_non_think={prev_message_count})...")
    await asyncio.sleep(1.0)
    
    last_text = ""
    unchanged_time = 0
    wait_time = 0
    saw_thinking = False
    saw_main = False
    
    while wait_time < timeout_seconds:
        try:
            data = await page.evaluate('''() => {
                const circleBtn = document.querySelector('.ds-button--circle');
                const circleSvg = circleBtn ? (circleBtn.querySelector('svg')?.innerHTML || '') : '';
                const hasUpArrow = circleSvg.includes('M8.3125') || circleSvg.includes('0.980206');
                const hasStopIcon = circleSvg.includes('M2 4.88') || circleSvg.includes('linearGradient') || circleSvg.includes('rect');
                const isGenerating = hasStopIcon || (!hasUpArrow && !!circleBtn);

                const allMarkdowns = Array.from(document.querySelectorAll('.ds-markdown, .prose, .markdown-body'));
                const nonThinkMarkdowns = allMarkdowns.filter(m => !m.closest('.ds-think-content, [class*="think"], [class*="thought"], details'));
                const thinkMarkdowns = allMarkdowns.filter(m => !!m.closest('.ds-think-content, [class*="think"], [class*="thought"], details'));

                let mainText = "";
                if (nonThinkMarkdowns.length > 0) {
                    const lastMain = nonThinkMarkdowns[nonThinkMarkdowns.length - 1];
                    const clone = lastMain.cloneNode(true);
                    clone.querySelectorAll('.ds-think-content, [class*="think"], [class*="thought"], details').forEach(t => t.remove());
                    mainText = clone.innerText.trim();
                }

                let thinkText = "";
                if (thinkMarkdowns.length > 0) {
                    thinkText = thinkMarkdowns[thinkMarkdowns.length - 1].innerText.trim();
                }

                return {
                    nonThinkCount: nonThinkMarkdowns.length,
                    text: mainText,
                    thinkText: thinkText,
                    isGenerating: isGenerating,
                    hasUpArrow: hasUpArrow
                };
            }''')
            
            current_count = data.get("nonThinkCount", 0)
            current_text = data.get("text", "")
            think_text = data.get("thinkText", "")
            is_generating = data.get("isGenerating", False)
            has_up_arrow = data.get("hasUpArrow", False)
            
            if think_text and not saw_thinking:
                saw_thinking = True
                logger.info(f"[🧠] DeepSeek dar hale fekr kardan ast... (Thinking: {len(think_text)} chars)")
                
            if current_count > prev_message_count and current_text != "":
                if not saw_main:
                    saw_main = True
                    logger.info(f"[📝] Response asli shoru shod... (Tole matn: {len(current_text)})")
                    
            # Phase 1: still in thinking phase or no main response yet
            if current_count <= prev_message_count or current_text == "":
                if wait_time % 10 == 0 and think_text:
                    logger.info(f"[🧠] Hamchenan dar hale fekr kardan... ({len(think_text)} chars)")
                await asyncio.sleep(0.8)
                wait_time += 1
                continue
                
            # Phase 2: main response is arriving
            if current_text == last_text:
                unchanged_time += 1
                if (has_up_arrow or not is_generating) and unchanged_time >= 2:
                    logger.info(f"[✅] Javabe nahaee ba movafaghiat takmil shod (Tole matn: {len(current_text)}).")
                    return current_text
                elif unchanged_time >= 4:
                    logger.info(f"[✅] Javabe nahaee paydar shod (Tole matn: {len(current_text)}).")
                    return current_text
            else:
                last_text = current_text
                unchanged_time = 0
                
        except Exception as e:
            logger.debug(f"Evaluate error during wait: {e}")
            
        await asyncio.sleep(0.8)
        wait_time += 1
        
    if last_text:
        logger.warning(f"[⚠️] Timeout reached with partial/full main text ({len(last_text)} chars). Returning it.")
        return last_text
        
    raise TimeoutError("[❌] DeepSeek timeout: Faghat ghesmate fekr kardan anjam shod va javabe nahaee daryaft nashod!")

def clean_think_tags(text: str) -> str:
    if not text:
        return ""
    cleaned = re.sub(r'(?is)<think>.*?</think>', '', text)
    cleaned = re.sub(r'(?is)<think>.*', '', cleaned)
    return cleaned.strip()

async def set_deepthink_mode(page, enable: Optional[bool]):
    if enable is None:
        return
    try:
        is_selected = await page.evaluate('''() => {
            const btns = Array.from(document.querySelectorAll('div, button, span'));
            const dt = btns.find(b => (b.innerText || '').trim() === 'DeepThink');
            if (!dt) return null;
            const parent = dt.closest('div[role="button"], button') || dt;
            return parent.classList.contains('ds-toggle-button--selected');
        }''')
        if is_selected is not None and is_selected != enable:
            dt_locator = page.locator("text='DeepThink'").first
            if await dt_locator.is_visible():
                logger.info(f"[🧠] Setting DeepThink mode to {enable}...")
                await dt_locator.click()
                await asyncio.sleep(0.5)
    except Exception as e:
        logger.warning(f"[DeepThink Mode] Failed to set mode to {enable}: {e}")

async def send_prompt_to_page(page, box_locator, prompt_text: str, prev_count: int, stage_name: str) -> str:
    logger.info(f"[🔍] Dar hale taype va ersale {stage_name}...")
    
    # Wait up to 35 seconds for textarea to be ready
    has_input = False
    for _ in range(35):
        try:
            has_input = await asyncio.wait_for(page.evaluate("""() => {
                const el = document.querySelector('textarea');
                return !!el;
            }"""), timeout=5.0)
            if has_input:
                break
        except Exception:
            pass
        await asyncio.sleep(1.0)
        
    if not has_input:
        raise RuntimeError(f"[{stage_name}] Textarea not ready after 35s.")
        
    await asyncio.sleep(random.uniform(0.3, 0.6))
    
    inserted = False
    try:
        inserted = await page.evaluate('''
            (text) => {
                const el = document.querySelector("textarea");
                if (!el) return false;
                const setter = Object.getOwnPropertyDescriptor(window.HTMLTextAreaElement.prototype, "value").set;
                setter.call(el, text);
                el.dispatchEvent(new Event("input", {bubbles: true}));
                el.dispatchEvent(new Event("change", {bubbles: true}));
                return true;
            }
        ''', prompt_text)
    except Exception as e:
        logger.warning(f"[{stage_name}] Prototype value setter failed ({e}), trying locator.fill...")

    if not inserted:
        try:
            await box_locator.fill(prompt_text)
            inserted = True
        except Exception as fe:
            logger.error(f"[{stage_name}] Locator fill failed: {fe}")
            raise RuntimeError(f"[{stage_name}] Failed to enter prompt into textarea.")
            
    await asyncio.sleep(random.uniform(0.3, 0.6))
    logger.info(f"[🚀] Zadan e dokme Enter baraye {stage_name}...")
    
    # Click submit button or press Enter
    sent = False
    try:
        sent = await page.evaluate("""() => {
            const circleBtn = document.querySelector('.ds-button--circle, button[aria-label*="Send" i], button[type="submit"]');
            if (circleBtn && !circleBtn.disabled) {
                circleBtn.click();
                return true;
            }
            return false;
        }""")
    except Exception:
        pass
        
    if not sent:
        await box_locator.press("Enter")
    
    raw_answer = await wait_for_deepseek_generation(page, prev_count, timeout_seconds=300)
    cleaned = clean_think_tags(raw_answer)
    logger.info(f"[✅] Javabe {stage_name} daryaft shod. (Tole matn: {len(cleaned)})")
    return cleaned

def _clean_storage_cookies(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    MAP = {"no_restriction": "None", "none": "None", "lax": "Lax", "strict": "Strict"}
    
    def is_cf(c):
        n = c.get('name', '').lower()
        d = c.get('domain', '').lower()
        return 'cf_' in n or '__cf' in n or 'cloudflare' in n or 'cloudflare' in d

    if isinstance(raw, list):
        clean = [c for c in raw if not is_cf(c)]
        for c in clean:
            if "sameSite" in c:
                c["sameSite"] = MAP.get(str(c["sameSite"]).lower(), "Lax")
        return {"cookies": clean, "origins": []}
        
    cookies = raw.get("cookies", [])
    clean = [c for c in cookies if not is_cf(c)]
    for c in clean:
        if "sameSite" in c:
            c["sameSite"] = MAP.get(str(c["sameSite"]).lower(), "Lax")
    raw["cookies"] = clean
    raw.setdefault("origins", [])
    return raw

async def execute_deepseek_turn(account_index: int, p1: str, p2: Optional[str] = None, deepthink: Optional[bool] = None):
    cookie_path = os.path.join(COOKIES_DIR, f"cookie_{account_index}.json")
    if not os.path.exists(cookie_path):
        raise FileNotFoundError(f"Cookie file not found: {cookie_path}")
        
    screen_w, screen_h = random.choice(RESOLUTIONS)
    logger.info(f"[🔄] Dar hale estefade az DeepSeek Account {account_index} (Camoufox Stealth, Viewport: {screen_w}x{screen_h})...")
    
    storage = _clean_storage_cookies(cookie_path)
    from camoufox.async_api import AsyncCamoufox
    
    async with AsyncCamoufox(headless="virtual", humanize=True, geoip=True) as browser:
        context = await browser.new_context(
            storage_state=storage,
            viewport={"width": screen_w, "height": screen_h}
        )
        page = await context.new_page()
        
        async def _block_heavy(route):
            req = route.request
            r_url = req.url.lower()
            if "cloudflare" in r_url or "turnstile" in r_url or "challenge" in r_url:
                await route.continue_()
            elif req.resource_type in ("image", "media", "font"):
                await route.abort()
            else:
                await route.continue_()

        await page.route("**/*", _block_heavy)
        
        try:
            logger.info(f"[Account {account_index}] Navigating to chat.deepseek.com...")
            await page.goto("https://chat.deepseek.com/", wait_until="domcontentloaded", timeout=60000)
            
            # Check and wait for Cloudflare Turnstile if present
            for _ in range(15):
                title = await page.title()
                url = page.url.lower()
                if "just a moment" not in title.lower() and "challenge" not in url:
                    break
                await asyncio.sleep(1.0)
            
            title = await page.title()
            if "just a moment" in title.lower() or "challenge" in page.url.lower():
                logger.error(f"[Account {account_index}] Cloudflare challenge detected.")
                raise RuntimeError(f"Cloudflare challenge encountered on DeepSeek account {account_index}")
                
            # Check for redirect to sign_in
            if "sign_in" in page.url or "login" in page.url:
                logger.warning(f"[AUTH] Account {account_index} session is logged out or expired.")
                raise Exception(f"AccountLoggedOut: Account {account_index} needs re-login.")
                
            # Check and dismiss modal popups if any
            for _ in range(3):
                try:
                    dismissed = await page.evaluate("""() => {
                        const btns = Array.from(document.querySelectorAll('button, div[role="button"], span'));
                        const target = btns.find(b => {
                            const t = (b.innerText || '').trim().toLowerCase();
                            return ['got it', 'i understand', 'confirm', 'agree', 'accept', 'close', 'next', 'acknowledge'].some(k => t.includes(k));
                        });
                        if (target && !target.disabled) {
                            target.click();
                            return true;
                        }
                        return false;
                    }""")
                    if dismissed:
                        await asyncio.sleep(1.0)
                    else:
                        break
                except Exception:
                    break

            box = page.locator("textarea").first
            await box.wait_for(state="visible", timeout=30000)
            
            if deepthink is not None:
                await set_deepthink_mode(page, deepthink)
            
            # Stage 1
            prev_count = await get_deepseek_message_count(page)
            ans1 = await send_prompt_to_page(page, box, p1, prev_count, "Stage 1")
            
            lower_ans1 = ans1.lower()
            if any(phrase in lower_ans1 for phrase in RATE_LIMIT_PHRASES) and len(ans1) < 150:
                logger.warning(f"[RATE-LIMIT] Account {account_index} momkene limit shode bashe: {ans1}")
                raise Exception(f"RateLimitDetected: {ans1}")
                
            ans2 = ""
            if p2:
                logger.info("[⏳] Sabre kootah baraye amade shodane chat box baraye Stage 2...")
                await asyncio.sleep(random.uniform(1.2, 2.2))
                
                await box.wait_for(state="visible", timeout=30000)
                prev_count = await get_deepseek_message_count(page)
                ans2 = await send_prompt_to_page(page, box, p2, prev_count, "Stage 2")
                
                lower_ans2 = ans2.lower()
                if any(phrase in lower_ans2 for phrase in RATE_LIMIT_PHRASES) and len(ans2) < 150:
                    logger.warning(f"[RATE-LIMIT] Account {account_index} dar Stage 2 limit shod: {ans2}")
                    raise Exception(f"RateLimitDetected: {ans2}")
                    
            final_text = ans2 if p2 else ans1
            if not final_text or len(final_text.strip()) == 0:
                raise Exception("Javab tolid shod vali matn khali bood ya faghat fekr kard.")
                
            try:
                await context.storage_state(path=cookie_path)
                logger.info(f"[💾] Cookies account {account_index} ba movafaghiat update va zakhire shod.")
            except Exception as se:
                logger.warning(f"[⚠️] Error dar zakhireye storage state: {se}")
                
            return {
                "status": "success",
                "account_used": account_index,
                "response": final_text,
                "stage1_response": ans1,
                "stage2_response": ans2 if p2 else ans1
            }
            
        finally:
            try:
                await page.close()
                await context.close()
            except Exception:
                pass
            gc.collect()

async def deepseek_keep_alive_worker():
    logger.info("[KEEP-ALIVE] Auto keep-alive polling disabled to prevent datacenter IP detection and bans.")
    while True:
        await asyncio.sleep(86400)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global account_pool
    _clean_zombie_browsers()
    account_pool = AccountPool(COOKIES_DIR)
    keep_alive_task = asyncio.create_task(deepseek_keep_alive_worker())
    logger.info("[🚀] DeepSeek Scaled Gateway (5 Concurrent, 25 Accounts, Shop Caching) faal shod.")
    yield
    keep_alive_task.cancel()
    _clean_zombie_browsers()
    logger.info("[🛑] DeepSeek Scaled Gateway motavaghef shod.")

app = FastAPI(title="DeepSeek Scaled Stealth API Gateway", lifespan=lifespan)

class PromptRequest(BaseModel):
    prompt: Optional[str] = None
    prompt1: Optional[str] = None
    prompt2: Optional[str] = ""
    stage1_prompt: Optional[str] = None
    stage1_data: Optional[str] = None
    stage2_prompt: Optional[str] = None
    stage2_data: Optional[str] = None
    deepthink: Optional[bool] = None

class AskRequest(BaseModel):
    prompt: str
    deepthink: Optional[bool] = None

class ChatMessage(BaseModel):
    role: str
    content: str

class ChatCompletionRequest(BaseModel):
    model: Optional[str] = "deepseek-chat"
    messages: List[ChatMessage]
    deepthink: Optional[bool] = None

@app.get("/")
@app.head("/")
async def root_ping():
    active_accs = account_pool.total_count if account_pool else 0
    return {
        "status": "ok",
        "message": "Server is Awake!",
        "service": f"DeepSeek Scaled Stealth API ({active_accs} Accounts)",
        "active_accounts": active_accs,
        "max_concurrent_browsers": MAX_CONCURRENT_BROWSERS
    }

@app.get("/health")
async def health_check():
    active = account_pool.total_count if account_pool else 0
    return {
        "status": "ok",
        "total_sessions": active,
        "active_sessions": active,
        "max_concurrent_browsers": MAX_CONCURRENT_BROWSERS,
        "service": "DeepSeek Scaled Gateway for Shop Bots"
    }

@app.post("/api/deepseek/user")
async def get_deepseek_response(req: PromptRequest):
    global account_pool
    if not account_pool or account_pool.total_count == 0:
        raise HTTPException(status_code=500, detail="Hich accounti faal nist (cookie nadarad)!")
        
    p1 = req.prompt1 or req.prompt
    if not p1 and req.stage1_prompt:
        p1 = req.stage1_prompt.strip()
        if req.stage1_data:
            p1 += (
                f"\n\n================================================================================\n"
                f"### RAW MARKET DATA INPUT\n"
                f"================================================================================\n\n"
                f"```json\n{req.stage1_data.strip()}\n```\n"
                f"================================================================================"
            )

    p2 = req.prompt2
    if not p2 and req.stage2_prompt:
        p2 = req.stage2_prompt.strip()
        if req.stage2_data:
            p2 += (
                f"\n\n================================================================================\n"
                f"### CONFLUENCE INDICATORS DATA INPUT\n"
                f"================================================================================\n\n"
                f"```json\n{req.stage2_data.strip()}\n```\n"
                f"================================================================================"
            )

    if not p1:
        raise HTTPException(status_code=400, detail="prompt1 ya stage1_prompt bayad ersal shavad.")

    max_retries = min(3, account_pool.total_count)
    last_error = None
    
    async with BROWSER_SEMAPHORE:
        for attempt in range(max_retries):
            account_index = await account_pool.acquire(is_high_priority=True)
            try:
                result = await asyncio.wait_for(
                    execute_deepseek_turn(account_index, p1, p2, deepthink=req.deepthink),
                    timeout=240.0
                )
                await account_pool.release(account_index, was_successful=True)
                return result
            except Exception as e:
                err_str = str(e)
                last_error = err_str
                logger.error(f"[!] Khata dar Account {account_index} (Attempt {attempt+1}/{max_retries}): {err_str}")
                is_rate_limit = "RateLimit" in err_str or any(phrase in err_str.lower() for phrase in RATE_LIMIT_PHRASES)
                cooldown_time = 0.75 if is_rate_limit else 0.05
                await account_pool.release(account_index, put_on_cooldown_hours=cooldown_time, was_successful=False)
                await asyncio.sleep(random.uniform(0.5, 1.5))
                
    raise HTTPException(status_code=500, detail=f"DeepSeek Khata dar processing pas az {max_retries} talash: {last_error}")

@app.post("/v1/chat/completions")
async def chat_completions(req: ChatCompletionRequest):
    global account_pool
    if not account_pool or account_pool.total_count == 0:
        raise HTTPException(status_code=500, detail="No active DeepSeek accounts available.")
        
    system_parts = []
    user_parts = []
    
    for msg in req.messages:
        role = msg.role.lower()
        if role == "system":
            system_parts.append(msg.content)
        elif role in ("user", "human"):
            user_parts.append(msg.content)
        elif role in ("assistant", "ai"):
            user_parts.append(f"[PREVIOUS ASSISTANT REPLY]: {msg.content}")
            
    full_prompt = ""
    if system_parts:
        full_prompt += "SYSTEM INSTRUCTIONS:\n" + "\n".join(system_parts) + "\n\n"
    if user_parts:
        full_prompt += "\n\n".join(user_parts)
    else:
        full_prompt += "Proceed."

    cache_key = hashlib.sha256(full_prompt.strip().lower().encode("utf-8")).hexdigest()
    cached_text = await response_cache.get(cache_key)
    if cached_text:
        logger.info(f"[⚡ CACHE HIT] Responding from memory cache (Key: {cache_key[:8]})...")
        return {
            "id": f"chatcmpl-{uuid.uuid4().hex[:12]}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": req.model,
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": cached_text
                    },
                    "finish_reason": "stop"
                }
            ],
            "usage": {
                "prompt_tokens": len(full_prompt.split()),
                "completion_tokens": len(cached_text.split()),
                "total_tokens": len(full_prompt.split()) + len(cached_text.split())
            }
        }

    max_retries = min(3, account_pool.total_count)
    last_error = None
    
    async with BROWSER_SEMAPHORE:
        for attempt in range(max_retries):
            account_index = await account_pool.acquire(is_high_priority=False)
            try:
                logger.info(f"[🛍️ SHOP-AI] DeepSeek task using Account {account_index}...")
                result = await asyncio.wait_for(
                    execute_deepseek_turn(account_index, p1=full_prompt, p2=None, deepthink=req.deepthink),
                    timeout=240.0
                )
                await account_pool.release(account_index, was_successful=True)
                
                resp_text = result["response"]
                await response_cache.set(cache_key, resp_text)

                return {
                    "id": f"chatcmpl-{uuid.uuid4().hex[:12]}",
                    "object": "chat.completion",
                    "created": int(time.time()),
                    "model": req.model,
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": resp_text
                            },
                            "finish_reason": "stop"
                        }
                    ],
                    "usage": {
                        "prompt_tokens": len(full_prompt.split()),
                        "completion_tokens": len(resp_text.split()),
                        "total_tokens": len(full_prompt.split()) + len(resp_text.split())
                    }
                }
            except Exception as e:
                err_str = str(e)
                last_error = err_str
                logger.error(f"[!] Error on Account {account_index} (Attempt {attempt+1}/{max_retries}): {err_str}")
                is_rate_limit = "RateLimit" in err_str or any(phrase in err_str.lower() for phrase in RATE_LIMIT_PHRASES)
                cooldown_time = 0.75 if is_rate_limit else 0.05
                await account_pool.release(account_index, put_on_cooldown_hours=cooldown_time, was_successful=False)
                await asyncio.sleep(random.uniform(0.5, 1.5))
                
    raise HTTPException(status_code=500, detail=f"Shop ChatCompletion failed after {max_retries} attempts: {last_error}")

@app.post("/ask")
async def ask_endpoint(req: AskRequest):
    global account_pool
    if not account_pool or account_pool.total_count == 0:
        raise HTTPException(status_code=500, detail="No active DeepSeek accounts available.")
        
    cache_key = hashlib.sha256(req.prompt.strip().lower().encode("utf-8")).hexdigest()
    cached_text = await response_cache.get(cache_key)
    if cached_text:
        return {"status": "ok", "response": cached_text, "account_used": "cache"}

    async with BROWSER_SEMAPHORE:
        account_index = await account_pool.acquire(is_high_priority=False)
        try:
            result = await asyncio.wait_for(
                execute_deepseek_turn(account_index, p1=req.prompt, p2=None, deepthink=req.deepthink),
                timeout=240.0
            )
            await account_pool.release(account_index, was_successful=True)
            await response_cache.set(cache_key, result["response"])
            return {"status": "ok", "response": result["response"], "account_used": account_index}
        except Exception as e:
            await account_pool.release(account_index, put_on_cooldown_hours=0.05, was_successful=False)
            raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8088)
