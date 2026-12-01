import asyncio
import html
import json
import os
import random
import re
import signal
import time
import traceback
from datetime import datetime, timedelta, timezone

import firebase_admin
from firebase_admin import credentials, db
from telethon import TelegramClient, errors, events, utils
from telethon.sessions import StringSession
from telethon.tl.functions.channels import (GetChannelsRequest, GetMessagesRequest,
                                            JoinChannelRequest, LeaveChannelRequest)
from telethon.tl.functions.payments import GetGiveawayInfoRequest
from telethon.tl.types import (Channel, InputMessageID, InputPeerChannel,
                               InputPeerChannelFromMessage, MessageMediaGiveaway,
                               PeerChannel)

DEFAULT_CHANNELS = ("FreeTGstarsGiveaway,giveawayads,FreeTelegramPremiumGiveawaysHub,"
                    "StarsGiveawayHub,starsgiftmm")
MY_COUNTRY = "BD"
BD = timezone(timedelta(hours=6))

CHANNEL_DELAY = (10, 30)           # দুই চ্যানেল join এর মাঝে (সেকেন্ড)
GAP_FREE = (5 * 60, 10 * 60)       # দুই giveaway এর মাঝে
GAP_BUSY = (3 * 60, 5 * 60)        # চাপের সময়
LIMIT_NORMAL, LIMIT_PREMIUM = 480, 980
SCAN_EVERY = 30 * 60
LEAVE_AFTER_END = 24 * 3600
RETRY_AFTER = 10 * 60              # আটকে গেলে একই giveaway আবার চেষ্টার আগে
KEEP_WON = 7 * 24 * 3600
STAGGER_MAX = 4 * 60               # আইডিগুলোর join শুরুর এলোমেলো দেরি
SHARED_KEEP = 3 * 24 * 3600

SECTIONS = ("giveaways", "channels", "last_ids", "stats", "meta")
FATAL = (errors.AuthKeyUnregisteredError, errors.AuthKeyDuplicatedError,
         errors.SessionRevokedError, errors.SessionExpiredError,
         errors.UserDeactivatedError, errors.UserDeactivatedBanError)

accounts = []
shared = {}
shared_root = None


def now():
    return int(time.time())


def fmt(ts):
    return datetime.fromtimestamp(ts, BD).strftime("%d-%m-%Y %I:%M %p")


def today():
    return datetime.fromtimestamp(now(), BD).strftime("%Y-%m-%d")


def ck(channel_id):
    return f"c{channel_id}"


def prize_text(g):
    parts = []
    if g.stars:
        parts.append(f"{g.stars} Stars")
    if g.months:
        parts.append(f"{g.months} মাস Premium")
    if g.prize_description:
        parts.append(g.prize_description)
    return ", ".join(parts) or "অজানা"


def stagger(until):
    window = max(0, min(STAGGER_MAX, (until - now()) // 5))
    return now() + int(random.uniform(0, window))


def session_specs():
    sessions = {int(m.group(1)): v.strip() for k, v in os.environ.items()
                if (m := re.fullmatch(r"SESSION(\d+)", k)) and v.strip()}
    if 1 not in sessions and os.environ.get("SESSION_STRING", "").strip():
        sessions[1] = os.environ["SESSION_STRING"].strip()
    return [(f"session{n}", sessions[n]) for n in sorted(sessions)]


async def publish(key, entry):
    shared[key] = entry
    try:
        await asyncio.to_thread(shared_root.child(key).set, entry)
    except Exception as e:
        print("shared সেইভ হয়নি:", type(e).__name__, e)


async def share(acc, key, r, skip=False):
    """সবার জন্য সাধারণ তালিকায় রাখে; নতুন হলে True ফেরত দেয়"""
    if key in shared:
        return False
    entry = {name: r[name] for name in ("source", "msg_id", "found_in", "until", "prize",
                                         "winners", "channels", "names", "priority")}
    entry.update(by=acc.name, skip=skip, at=now())
    await publish(key, entry)
    return True


async def prune_shared():
    for key, s in list(shared.items()):
        if s.get("until", 0) < now() - SHARED_KEEP:
            shared.pop(key, None)
            try:
                await asyncio.to_thread(shared_root.child(key).delete)
            except Exception as e:
                print("shared মুছতে পারেনি:", type(e).__name__, e)


async def deliver(target, text, pin):
    for _ in range(3):
        try:
            message = await target.client.send_message("me", text, parse_mode="html",
                                                       link_preview=False)
            if pin:
                await target.client.pin_message("me", message, notify=False)
            return True
        except errors.FloodWaitError as e:
            if e.seconds > 120:
                return False
            await asyncio.sleep(e.seconds + 5)
        except Exception as e:
            print(f"[{target.name}] মেসেজ পাঠানো যায়নি:", type(e).__name__, e)
            return False
    return False


async def post_notice(acc, text, pin=False):
    """সব মেসেজ প্রথম চালু আইডির Saved Messages এ যায়, সেটা না পারলে নিজের আইডিতে"""
    alive = [a for a in accounts if not a.dead]
    if acc is not None and len(accounts) > 1:
        text = f"<b>[{acc.name}]</b> {text}"
    targets = alive[:1]
    if acc is not None and not acc.dead and acc not in targets:
        targets.append(acc)
    for target in targets:
        if await deliver(target, text, pin):
            return


class Account:
    def __init__(self, name, session, api_id, api_hash):
        self.name = name
        self.client = TelegramClient(StringSession(session), api_id, api_hash,
                                     flood_sleep_threshold=0)
        self.root = db.reference(f"giveaway_bot/accounts/{name}")
        self.state = {section: {} for section in SECTIONS}
        self.main_ids = set()
        self.member_ids = set()
        self.me_info = {"premium": False, "channel_count": 0}
        self.dead = False

    async def load(self, migrate):
        stored = await asyncio.to_thread(self.root.get) or {}
        if not stored and migrate:
            for section in SECTIONS:
                stored[section] = await asyncio.to_thread(
                    db.reference(f"giveaway_bot/{section}").get) or {}
            if any(stored.values()):
                await asyncio.to_thread(self.root.set, stored)
        for section in SECTIONS:
            self.state[section].update(stored.get(section) or {})
        for r in self.state["giveaways"].values():
            r.setdefault("channels", [])
            r.setdefault("note", "")

    async def connect(self):
        try:
            await self.client.connect()
            return await self.client.is_user_authorized()
        except Exception as e:
            print(f"[{self.name}] চালু করা যায়নি:", type(e).__name__, e)
            return False

    def limit(self):
        return LIMIT_PREMIUM if self.me_info["premium"] else LIMIT_NORMAL

    async def save(self, section, key, value):
        self.state[section][key] = value
        try:
            await asyncio.to_thread(self.root.child(section).child(key).set, value)
        except Exception as e:
            print(f"[{self.name}] Firebase সেইভ হয়নি:", type(e).__name__, e)

    async def bump(self, name):
        day = dict(self.state["stats"].get(today(), {}))
        day[name] = day.get(name, 0) + 1
        await self.save("stats", today(), day)

    async def notify(self, text, pin=False):
        await post_notice(self, text, pin)

    async def flood(self, seconds):
        until = now() + seconds + 10
        if until > self.state["meta"].get("flood_until", 0):
            await self.save("meta", "flood_until", until)
            await self.notify(f"⏸ Telegram limit দিয়েছে।\n{fmt(until)} পর্যন্ত join/leave বন্ধ থাকবে।")

    def blocked(self):
        return now() < self.state["meta"].get("flood_until", 0)

    def link_of(self, channel_id, names=None):
        c = self.state["channels"].get(ck(channel_id)) or (names or {}).get(ck(channel_id)) or {}
        title = html.escape(c.get("title") or str(channel_id))
        if c.get("username"):
            return f'<a href="https://t.me/{c["username"]}">{title}</a>'
        return f"{title} (private)"

    def title_of(self, channel_id, r):
        c = (self.state["channels"].get(ck(channel_id))
             or (r.get("names") or {}).get(ck(channel_id)) or {})
        return c.get("title") or str(channel_id)

    def mark_member(self, chat):
        if chat.left:
            self.member_ids.discard(chat.id)
        else:
            self.member_ids.add(chat.id)

    async def remember(self, chat, via=None):
        """চ্যানেলের তথ্য সেইভ (restart এর পরেও লাগে)"""
        key = ck(chat.id)
        record = dict(self.state["channels"].get(key, {}))
        new = {"id": chat.id, "title": chat.title}
        if getattr(chat, "min", False):
            # min তথ্যের access_hash/username ভরসাযোগ্য না, ভালো তথ্যের উপর লেখা যাবে না
            new["access_hash"] = record.get("access_hash", "0")
            new["username"] = record.get("username", "")
            if via:
                new["via"] = list(via)
        else:
            new["username"] = chat.username or ""
            new["access_hash"] = str(chat.access_hash or record.get("access_hash", 0))
        if any(record.get(k) != v for k, v in new.items()):
            record.update(new)
            await self.save("channels", key, record)

    def usable(self, channel_id):
        c = self.state["channels"].get(ck(channel_id))
        return bool(c) and (c.get("access_hash", "0") != "0" or bool(c.get("via")))

    def input_peer(self, channel_id):
        c = self.state["channels"][ck(channel_id)]
        if c.get("access_hash", "0") == "0" and c.get("via"):
            source_id, msg_id = c["via"]
            return InputPeerChannelFromMessage(self.input_peer(source_id), msg_id, channel_id)
        return InputPeerChannel(channel_id, int(c["access_hash"]))

    async def resolve(self, channel_id, names=None):
        """চ্যানেলটা এই আইডি দিয়ে ব্যবহারযোগ্য করে; না পারলে False"""
        if self.usable(channel_id):
            return True
        record = self.state["channels"].get(ck(channel_id)) or {}
        username = record.get("username") or ((names or {}).get(ck(channel_id)) or {}).get("username")
        if not username:
            return False
        try:
            chat = await self.client.get_entity(username)
        except (errors.FloodWaitError, *FATAL):
            raise
        except Exception as e:
            print(f"[{self.name}] চ্যানেল খোঁজা যায়নি:", username, type(e).__name__)
            return False
        if not isinstance(chat, Channel) or chat.id != channel_id:
            return False
        await self.remember(chat)
        self.mark_member(chat)
        return True

    async def full_chat(self, chat):
        """min চ্যানেলের পুরো তথ্য আনার চেষ্টা"""
        record = self.state["channels"].get(ck(chat.id), {})
        try:
            if record.get("access_hash", "0") != "0":
                result = await self.client(GetChannelsRequest([self.input_peer(chat.id)]))
                return result.chats[0]
            username = chat.username or record.get("username")
            if username:
                found = await self.client.get_entity(username)
                if found.id == chat.id:
                    return found
        except (errors.FloodWaitError, *FATAL):
            raise
        except Exception as e:
            print(f"[{self.name}] চ্যানেলের পুরো তথ্য পাওয়া যায়নি:", chat.id, type(e).__name__)
        return chat

    async def fetch_post(self, channel_id, msg_id):
        """পোস্ট আর তার সাথের চ্যানেলগুলোর তথ্য আনে"""
        result = await self.client(GetMessagesRequest(self.input_peer(channel_id),
                                                      [InputMessageID(msg_id)]))
        chats = {c.id: c for c in result.chats if isinstance(c, Channel)}
        for chat_id, chat in list(chats.items()):
            if getattr(chat, "min", False):
                chat = chats[chat_id] = await self.full_chat(chat)
            await self.remember(chat, via=(channel_id, msg_id))
            if not getattr(chat, "min", False):
                self.mark_member(chat)
        message = result.messages[0] if result.messages else None
        return message, chats

    async def detect(self, message, chat, live=False):
        g = getattr(message, "media", None)
        if not isinstance(g, MessageMediaGiveaway):
            return
        until = int(g.until_date.timestamp())
        if until <= now():
            return

        source_id, msg_id = chat.id, message.id
        fwd = message.fwd_from
        if fwd and isinstance(fwd.from_id, PeerChannel) and fwd.channel_post:
            source_id, msg_id = fwd.from_id.channel_id, fwd.channel_post
        key = f"g{source_id}_{msg_id}"
        if key in self.state["giveaways"]:
            return

        await self.remember(chat)
        await self.fetch_post(chat.id, message.id)
        if key in self.state["giveaways"]:  # অপেক্ষার ফাঁকে অন্য জায়গা থেকে যোগ হতে পারে
            return

        names = {}
        for i in set(g.channels) | {source_id, chat.id}:
            c = self.state["channels"].get(ck(i))
            if c:
                names[ck(i)] = {"title": c.get("title", ""), "username": c.get("username", "")}

        record = {
            "source": source_id, "msg_id": msg_id, "seen_in": chat.id, "seen_msg": message.id,
            "found_in": chat.id, "until": until, "prize": prize_text(g), "winners": g.quantity,
            "channels": list(g.channels), "names": names,
            "priority": bool(live and chat.id in self.main_ids),
            "status": "pending", "found": now(), "note": "", "not_before": stagger(until),
        }
        if g.countries_iso2 and MY_COUNTRY not in g.countries_iso2:
            record["status"] = "skipped"
            await self.save("giveaways", key, record)
            if await share(self, key, record, skip=True):
                await self.notify(self.report(record, "❌ join করা হয়নি: বাংলাদেশের জন্য না"))
            return
        await self.save("giveaways", key, record)
        await share(self, key, record)
        print(f"[{self.name}] নতুন giveaway:", key, record["prize"])

    async def adopt(self):
        """অন্য আইডির পাওয়া giveaway নিজের তালিকায় তুলে নেয়"""
        for key, s in list(shared.items()):
            if key in self.state["giveaways"] or s.get("skip") or s["until"] <= now():
                continue
            record = {
                "source": s["source"], "msg_id": s["msg_id"], "seen_in": 0, "seen_msg": 0,
                "found_in": s["found_in"], "until": s["until"], "prize": s["prize"],
                "winners": s["winners"], "channels": list(s.get("channels", [])),
                "names": s.get("names", {}), "priority": bool(s.get("priority")),
                "status": "pending", "found": now(), "note": "", "borrowed": True,
                "not_before": stagger(s["until"]),
            }
            await self.save("giveaways", key, record)
            print(f"[{self.name}] অন্য আইডি থেকে নিলাম:", key, record["prize"])
        await prune_shared()

    def report(self, r, headline):
        names = r.get("names")
        channels = "\n".join(f"{n}. {self.link_of(i, names)}"
                             for n, i in enumerate(r["channels"], 1))
        found_in = r.get("found_in") or r["seen_in"]
        return (f"🎁 <b>{headline}</b>\n\n"
                f"পোস্ট পাওয়া গেছে: {self.link_of(found_in, names)}\n"
                f"Prize: {html.escape(r['prize'])}\n"
                f"Winner সংখ্যা: {r['winners']}\n"
                f"শেষ হবে: {fmt(r['until'])}\n\n"
                f"চ্যানেল:\n{channels}")

    async def giveaway_info(self, r):
        options = [(r["source"], r["msg_id"])]
        if r.get("seen_in"):
            options.append((r["seen_in"], r["seen_msg"]))
        for channel_id, msg_id in options:
            try:
                if not await self.resolve(channel_id, r.get("names")):
                    continue
                return await self.client(
                    GetGiveawayInfoRequest(self.input_peer(channel_id), msg_id))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return None
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] giveaway info পাওয়া যায়নি:", type(e).__name__)
        return None

    def pending(self):
        return [(k, r) for k, r in self.state["giveaways"].items() if r["status"] == "pending"]

    def count_needed(self, r):
        return sum(i not in self.member_ids for i in r["channels"])

    def pick(self):
        free = self.limit() - self.me_info["channel_count"]
        fits = []
        for k, r in self.pending():
            if r["until"] <= now() or r.get("retry_after", 0) > now() \
                    or r.get("not_before", 0) > now():
                continue
            needed = self.count_needed(r)
            if needed == 0 or needed <= free:
                fits.append((k, r))
        return min(fits, key=lambda x: (not x[1]["priority"], x[1]["until"]), default=None)

    def busy(self):
        """স্বাভাবিক গতিতে চললে কোনো giveaway মিস হবে কিনা"""
        t = now()
        for _, r in sorted(self.pending(), key=lambda x: x[1]["until"]):
            needed = self.count_needed(r)
            t += needed * 20
            if t >= r["until"]:
                return True
            if needed:                 # নতুন join না লাগলে বিরতিও নেই
                t += sum(GAP_FREE) // 2
        return False

    async def finish(self, key, r, status, headline):
        r.update(status=status, note=headline)
        await self.save("giveaways", key, r)
        if status in ("joined", "failed", "missed"):
            await self.bump("g_" + status)
        await self.notify(self.report(r, headline))

    async def postpone(self, key, r, note):
        """কিছুক্ষণ পরে আবার চেষ্টা; কারণ বদলালে তবেই সেইভ"""
        changed = r.get("note") != note
        r.update(note=note, retry_after=now() + RETRY_AFTER)
        if changed:
            await self.save("giveaways", key, r)

    async def join_giveaway(self, key, r):
        """True ফেরত দেয় যদি নতুন চ্যানেলে join করার চেষ্টা হয়"""
        if r.get("seen_in"):
            try:
                message, _ = await self.fetch_post(r["seen_in"], r["seen_msg"])
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return False
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] পোস্ট খোলা যায়নি, username দিয়ে চেষ্টা:", type(e).__name__)
            else:
                if not isinstance(getattr(message, "media", None), MessageMediaGiveaway):
                    await self.finish(key, r, "failed", "join হয়নি: পোস্টটা মুছে গেছে")
                    return False

        names = r.get("names")
        attempted, problems = False, []
        for channel_id in r["channels"]:
            if channel_id in self.member_ids:
                continue
            title = html.escape(self.title_of(channel_id, r))
            if self.me_info["channel_count"] >= self.limit():
                await self.postpone(key, r, "চ্যানেল সীমা ভরা")
                return attempted
            if attempted:
                await asyncio.sleep(random.uniform(*CHANNEL_DELAY))
            if self.blocked():
                return attempted
            try:
                if not await self.resolve(channel_id, names):
                    problems.append(f"{title}: private চ্যানেল, এই আইডি দিয়ে খোলা যায়নি")
                    continue
                attempted = True
                await self.client(JoinChannelRequest(self.input_peer(channel_id)))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return attempted          # pending থাকবে, পরে আবার চেষ্টা
            except errors.ChannelsTooMuchError:
                self.me_info["channel_count"] = max(self.me_info["channel_count"], self.limit())
                await self.postpone(key, r, "চ্যানেল সীমা ভরা")
                return attempted
            except errors.PeerFloodError:
                await self.flood(24 * 3600)
                return attempted
            except errors.InviteRequestSentError:
                problems.append(f"{title}: admin অনুমোদন লাগবে")
            except FATAL:
                raise
            except Exception as e:
                problems.append(f"{title}: {type(e).__name__}")
            else:
                self.me_info["channel_count"] += 1
                self.member_ids.add(channel_id)
                record = dict(self.state["channels"][ck(channel_id)])
                record.update(by_bot=True, joined_at=now())
                await self.save("channels", ck(channel_id), record)
                await self.bump("channels_joined")

        if problems:
            await self.finish(key, r, "failed", "join হয়নি\n" + "\n".join(problems))
            return attempted

        info = await self.giveaway_info(r)
        if getattr(info, "disallowed_country", None):
            await self.finish(key, r, "failed", "অংশগ্রহণ হয়নি: দেশ অনুমোদিত না")
        elif getattr(info, "joined_too_early_date", None):
            await self.finish(key, r, "failed", "অংশগ্রহণ হয়নি: শুধু নতুন subscriber দের জন্য")
        elif getattr(info, "admin_disallowed_chat_id", None):
            await self.finish(key, r, "failed", "অংশগ্রহণ হয়নি: আপনি সংশ্লিষ্ট চ্যানেলের admin")
        elif getattr(info, "participating", False):
            await self.finish(key, r, "joined", "join সফল ✅ অংশগ্রহণ নিশ্চিত")
        else:
            await self.finish(key, r, "joined",
                              "চ্যানেলে join হয়েছে ✅ (অংশগ্রহণ যাচাই করা যায়নি)")
        return attempted

    async def mark_missed(self):
        for key, r in self.pending():
            if r["until"] <= now():
                full = self.count_needed(r) > max(self.limit() - self.me_info["channel_count"], 0)
                reason = r["note"] or ("Telegram limit" if self.blocked() else
                                       "চ্যানেল সীমা ভরা" if full else "সময়মতো join করা যায়নি")
                await self.finish(key, r, "missed", f"মিস হয়েছে ❌ কারণ: {reason}")

    async def join_loop(self):
        await asyncio.sleep(random.uniform(5, 60))
        while True:
            try:
                await self.mark_missed()
            except FATAL:
                raise
            except Exception:
                traceback.print_exc()
            if not self.blocked() and now() >= self.state["meta"].get("next_join", 0):
                chosen = self.pick()
                if chosen:
                    try:
                        attempted = await self.join_giveaway(*chosen)
                    except FATAL:
                        raise
                    except Exception as e:
                        traceback.print_exc()
                        await self.postpone(*chosen, f"সমস্যা: {type(e).__name__}")
                        attempted = True       # join হয়ে থাকতে পারে, তাই বিরতি
                    if attempted:
                        gap = random.randint(*(GAP_BUSY if self.busy() else GAP_FREE))
                        await self.save("meta", "next_join", now() + gap)
            await asyncio.sleep(15)

    async def check_results(self):
        for key, r in list(self.state["giveaways"].items()):
            if r["status"] != "joined" or r["until"] > now() or self.blocked():
                continue
            info = await self.giveaway_info(r)
            if info is not None and hasattr(info, "finish_date"):
                r["ended"] = now()
                await self.bump("ended")
                if getattr(info, "refunded", False):
                    await self.finish(key, r, "cancelled", "giveaway বাতিল হয়েছে")
                elif info.winner:
                    r["won_at"] = now()
                    await self.bump("won")
                    await self.win(key, r, info)
                else:
                    await self.bump("lost")
                    await self.finish(key, r, "lost", "শেষ হয়েছে: জিতিনি")
            elif now() - r["until"] > 7 * 24 * 3600:
                await self.finish(key, r, "unknown", "৭ দিনেও ফলাফল পাওয়া যায়নি, নিজে দেখে নিন")
            await asyncio.sleep(3)

    async def win(self, key, r, info):
        r.update(status="won", note="win")
        await self.save("giveaways", key, r)
        text = self.report(r, "🏆 আপনি WIN করেছেন!")
        if getattr(info, "stars_prize", None):
            text += f"\n\nপেয়েছেন: {info.stars_prize} Stars"
        if getattr(info, "gift_code_slug", None):
            text += f"\n\nGift link (নিজে activate করুন): https://t.me/giftcode/{info.gift_code_slug}"
        text += f"\n\nচ্যানেলগুলো {fmt(r['won_at'] + KEEP_WON)} পর্যন্ত রাখা হবে।"
        await self.notify(text, pin=True)
        if r.get("seen_in") and self.usable(r["seen_in"]):
            try:
                sent = await self.client.forward_messages(
                    "me", r["seen_msg"], self.input_peer(r["seen_in"]))
                await self.client.pin_message("me", sent, notify=False)
            except Exception as e:
                print(f"[{self.name}] পোস্ট forward/pin হয়নি:", type(e).__name__)

    def can_leave(self, channel_id):
        c = self.state["channels"].get(ck(channel_id), {})
        if channel_id in self.main_ids or not c.get("by_bot"):
            return False
        hold = c.get("joined_at", 0) + LEAVE_AFTER_END
        for r in self.state["giveaways"].values():
            if channel_id not in r["channels"] and channel_id != r["source"]:
                continue
            if r["status"] in ("pending", "joined"):
                return False
            keep = r["won_at"] + KEEP_WON if r.get("won_at") else r["until"] + LEAVE_AFTER_END
            hold = max(hold, keep)
        return now() >= hold

    async def leave_old(self):
        for c in list(self.state["channels"].values()):
            if self.blocked():
                return
            if not self.can_leave(c["id"]) or not self.usable(c["id"]):
                continue
            record = dict(c, by_bot=False)
            try:
                await self.client(LeaveChannelRequest(self.input_peer(c["id"])))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return
            except (errors.UserNotParticipantError, errors.ChannelPrivateError):
                self.member_ids.discard(c["id"])
                await self.save("channels", ck(c["id"]), record)   # আগেই বের হয়ে গেছেন
                continue
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] leave হয়নি:", c["id"], type(e).__name__)
                continue
            self.me_info["channel_count"] -= 1
            self.member_ids.discard(c["id"])
            await self.save("channels", ck(c["id"]), record)
            await self.bump("left")
            await self.notify(f"🚪 Leave নেওয়া হয়েছে: {self.link_of(c['id'])}\nসময়: {fmt(now())}")
            await asyncio.sleep(random.uniform(30, 60))

    async def ensure_main(self, names):
        for name in names:
            try:
                chat = await self.client.get_entity(name)
                self.main_ids.add(chat.id)
                await self.remember(chat)
                if chat.left and not self.blocked():
                    await self.client(JoinChannelRequest(chat))
                    self.member_ids.add(chat.id)
                    await self.bump("channels_joined")
                    await self.notify(f"📌 মেইন চ্যানেলে join হয়েছে: {self.link_of(chat.id)}")
                    await asyncio.sleep(random.uniform(*CHANNEL_DELAY))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return
            except FATAL:
                raise
            except Exception as e:
                await self.notify(f"⚠️ মেইন চ্যানেল {html.escape(name)} এ সমস্যা: {type(e).__name__}")

    async def scan(self):
        """সব চ্যানেল-গ্রুপে আগের scan এর পরের নতুন পোস্ট দেখে"""
        self.me_info["premium"] = bool((await self.client.get_me()).premium)
        dialogs = [d async for d in self.client.iter_dialogs()
                   if isinstance(d.entity, Channel) and not d.entity.left]
        self.me_info["channel_count"] = len(dialogs)
        self.member_ids.clear()
        self.member_ids.update(d.entity.id for d in dialogs)
        for d in dialogs:
            chat, key = d.entity, ck(d.entity.id)
            record = self.state["channels"].get(key)
            if record and record.get("access_hash", "0") == "0":
                await self.remember(chat)
            last = self.state["last_ids"].get(key, 0)
            if not d.message or d.message.id <= last:
                continue
            try:
                async for message in self.client.iter_messages(
                        chat, min_id=last, limit=100 if last else 20):
                    await self.detect(message, chat)
                await self.save("last_ids", key, d.message.id)
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                await asyncio.sleep(e.seconds + 10)
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] scan সমস্যা:", chat.id, type(e).__name__, e)
            await asyncio.sleep(2)
        print(f"[{self.name}] scan শেষ: {len(dialogs)} চ্যানেল-গ্রুপ, অপেক্ষায় {len(self.pending())}")

    async def daily_report(self):
        day = self.state["meta"].get("report_day")
        if day == today():
            return
        if day:
            s = self.state["stats"].get(day, {})
            waiting = sum(r["status"] == "joined" for r in self.state["giveaways"].values())
            await self.notify(
                f"📊 <b>দৈনিক রিপোর্ট: {day}</b>\n\n"
                f"নতুন চ্যানেল/গ্রুপে join: {s.get('channels_joined', 0)}\n"
                f"Giveaway তে join: {s.get('g_joined', 0)}\n"
                f"join ব্যর্থ: {s.get('g_failed', 0)}\n"
                f"মিস: {s.get('g_missed', 0)}\n"
                f"শেষ হয়েছে: {s.get('ended', 0)}\n"
                f"Win: {s.get('won', 0)}\n"
                f"জিতিনি: {s.get('lost', 0)}\n"
                f"Leave: {s.get('left', 0)}\n\n"
                f"অপেক্ষায় আছে: {len(self.pending())}\n"
                f"ফলাফলের অপেক্ষায়: {waiting}\n"
                f"মোট চ্যানেল/গ্রুপ: {self.me_info['channel_count']}/{self.limit()}")
        await self.save("meta", "report_day", today())

    async def every(self, seconds, job):
        while True:
            try:
                await job()
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] {job.__name__} সমস্যা:", type(e).__name__, e)
            await asyncio.sleep(seconds)

    async def every_once(self, job):
        while True:
            try:
                return await job()
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                await asyncio.sleep(e.seconds + 10)

    async def delayed_scan(self, job):
        await asyncio.sleep(SCAN_EVERY)
        await self.every(SCAN_EVERY, job)

    async def watch(self):
        await self.client.disconnected
        raise ConnectionError(f"{self.name} এর সংযোগ বিচ্ছিন্ন হয়েছে")

    def from_main(self, event):
        return event.chat_id in {utils.get_peer_id(PeerChannel(i)) for i in self.main_ids}

    async def on_post(self, event):
        chat = await event.get_chat()
        if isinstance(chat, Channel):
            try:
                await self.detect(event.message, chat, live=True)
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)

    async def work(self, names):
        self.client.add_event_handler(self.on_post, events.NewMessage(func=self.from_main))

        async def scan_job():
            await self.ensure_main(names)
            await self.scan()

        await self.every_once(scan_job)
        tasks = [asyncio.create_task(c) for c in (
            self.join_loop(), self.every(600, self.check_results),
            self.every(600, self.leave_old), self.every(120, self.adopt),
            self.every(60, self.daily_report), self.delayed_scan(scan_job), self.watch())]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()


async def run_account(acc, names, delay):
    await asyncio.sleep(delay)
    try:
        await acc.work(names)
    except FATAL as e:
        acc.dead = True
        print(f"[{acc.name}] বন্ধ:", type(e).__name__)
        await post_notice(acc, f"⛔ এই আইডি বন্ধ হয়ে গেছে ({type(e).__name__})\n"
                               f"নতুন session বানিয়ে env এ দিন।")


async def health(reader, writer):
    await reader.read(1024)
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
    await writer.drain()
    writer.close()


async def main():
    global shared_root
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    await asyncio.start_server(health, "0.0.0.0", int(os.environ.get("PORT", 10000)))

    # deploy এর সময় পুরনো instance বন্ধ হওয়ার জন্য অপেক্ষা (একই session দুই জায়গায় চলা যাবে না)
    try:
        await asyncio.wait_for(stop.wait(), int(os.environ.get("STARTUP_DELAY", 120)))
        return
    except asyncio.TimeoutError:
        pass

    specs = session_specs()
    if not specs:
        raise SystemExit("SESSION1 (বা SESSION_STRING) পাওয়া যায়নি")

    firebase_admin.initialize_app(
        credentials.Certificate(json.loads(os.environ["FIREBASE_CREDENTIALS"])),
        {"databaseURL": os.environ["FIREBASE_DB_URL"]})
    shared_root = db.reference("giveaway_bot/shared/giveaways")
    shared.update(await asyncio.to_thread(shared_root.get) or {})

    api_id, api_hash = int(os.environ["API_ID"]), os.environ["API_HASH"]
    bad = []
    for index, (name, session) in enumerate(specs):
        acc = Account(name, session, api_id, api_hash)
        await acc.load(migrate=index == 0)
        if await acc.connect():
            accounts.append(acc)
        else:
            bad.append(name)
            try:
                await acc.client.disconnect()
            except Exception:
                pass
    if not accounts:
        raise SystemExit("কোনো SESSION চালু নেই, make_session.py দিয়ে নতুন করে বানান")

    names = [n.strip().rstrip("/").split("/")[-1].lstrip("@")
             for n in os.environ.get("MAIN_CHANNELS", DEFAULT_CHANNELS).split(",") if n.strip()]
    for name in bad:
        await post_notice(None, f"⚠️ {name} চালু করা যায়নি (session বাতিল বা সংযোগ সমস্যা)")
    await post_notice(None, "🟢 Giveaway bot চালু হয়েছে\nআইডি: " + ", ".join(a.name for a in accounts))

    tasks = [asyncio.create_task(run_account(a, names, i * random.uniform(20, 60)))
             for i, a in enumerate(accounts)]
    stopper = asyncio.create_task(stop.wait())
    running, crashed = set(tasks), False
    while running and not stop.is_set() and not crashed:
        done, _ = await asyncio.wait(running | {stopper}, return_when=asyncio.FIRST_COMPLETED)
        for task in done - {stopper}:
            running.discard(task)
            error = task.exception()
            if error:
                crashed = True
                print("bot বন্ধ হওয়ার কারণ:")
                traceback.print_exception(type(error), error, error.__traceback__)

    for task in (*running, stopper):
        task.cancel()
    await asyncio.gather(*running, return_exceptions=True)
    for acc in accounts:
        try:
            await acc.client.disconnect()
        except Exception:
            pass
    if not stop.is_set():
        raise SystemExit(1)   # Render আবার চালু করবে


if __name__ == "__main__":
    asyncio.run(main())
