"""Scheduled monitoring — the jobs the scheduler calls, writing straight to MSSQL.

FIVE JOBS, NOT TWELVE. Regulators are grouped by what their site will actually
answer, because that — not the regulator's importance — is what decides how often
and how expensively it can be checked.

    monitor_cheap_probes   daily    MOE, SDAIA, AML, MHRSD, ZATCA, KDIPA, MISA — ask each
                                    stored url for its version token, crawl only
                                    what moved. MOH rides along in the same job
                                    but skips the probe: its crawl already IS a
                                    cheap, self-describing signal (see below).
    monitor_sama           daily    ~3 seconds. SAMA publishes its own
                                    "what changed" page, so one request replaces
                                    6,101 probes — and it also DISCOVERS
                                    documents we do not hold, which a probe
                                    structurally cannot.
    monitor_mc             weekly   ~16 minutes. mc.gov.sa refuses plain HTTP
                                    clients, so no probe can answer and the
                                    CRAWL is the signal.
    monitor_cma            weekly   CMA's token is the current time and a
                                    confirm costs a full page fetch, so the
                                    crawl is the signal here too.
    monitor_mlcu           weekly   Egypt. No ETag, no Last-Modified, no sitemap
                                    lastmod, and its news page carries neither
                                    dates nor document links — every cheaper
                                    signal was measured and ruled out. SHIPPED
                                    DISABLED: the workbook has not been read yet.
    monitor_cbe            weekly   Twelve sources: the circulars API (one
                                    request, and it DISCOVERS) plus eleven
                                    browser crawls of the HTML sections. Weekly
                                    because of the eleven, not the one.
    monitor_bahrain_bourse weekly   Bahrain. One request (the site's own
                                    GetFaq API) returns all seven Legal
                                    Framework sections, ~90 documents. SHIPPED
                                    DISABLED: the workbook has not been read
                                    yet. Bahrain Bourse is an exchange, like
                                    the now-permanently-blocked
                                    saudiexchange.sa — see
                                    docs/HANDOFF_bahrain_bourse.md before
                                    touching this host.

WHERE THE ROWS GO

Straight into MSSQL, by the lead's decision 2026-08-16 — no workbook, no
approval step in the middle.

EXCELREPO IS NOT ON THIS PATH, AND MUST NOT BE PUT BACK ON IT. The class stays
in the repo (it is a working second implementation of the same contract, and
`promote` still replays a workbook when someone deliberately produces one), but
no scheduled job may write through it. Confirmed by the lead 2026-08-16: "data
should drop directly in db no excel needed... keep the repo but dont use it in
actual orch path".

That decision has a cost worth stating once: the workbook was the only place a
person saw rows before they entered the library. What replaces it is `status`
— every row arrives empty and a human sets active/reject — so the review moved
from before the write to after it, and nothing is lost as long as something
actually reads `WHERE status = ''`. `status` is still left EMPTY: the orchestrator's
`_set_status` puts the monitoring state in extra_meta and leaves the column for a
person, so "what arrived overnight and nobody has judged" is exactly

    SELECT * FROM regulations WHERE status = ''

Nothing here writes `active`. A pipeline that approves its own output is not an
approval.

SIMAH AND SAUDI EXCHANGE: A SCHEDULE THAT CANNOT VISIT THE SITE

Both were blocked by automated access from one address, so they used to have no
job at all -- and they must still never be RETRIED BY A MACHINE:

    saudiexchange.sa   Akamai 403 to everything, headless browser included, so
                       it is the IP being judged and not the User-Agent. It was
                       reachable at 18:27 on 2026-08-15 and blocked within two
                       hours, after one crawl plus repeated probes from this
                       address.
    simah.com          Cloudflare 1020-class block. The note in
                       config/change_signals.yml records that it was "triggered
                       by repeated iteration, not volume".

What caused those blocks was ITERATION, and the fix is a job that structurally
cannot iterate: monitor_simah and monitor_saudi_exchange read a SAVED page. A
schedule only replays it; the saved page's own clock (dynamic_crawler/formfill/
snapshot.py) decides when a live visit is allowed -- at most one, no retry, backing
off 6h/24h/72h/7d/14d after a block -- and only when `allow_live` is true, which
ships false. `skip_hosts` in config/change_signals.yml still stops a SWEEP touching
either host; that is a separate mechanism and stays.

Each entry there carries an `until` date, and that date is when a PERSON may
retest by hand -- a review date, not an expiry. Nothing here unblocks itself.
Turning `allow_live` on is that person's decision, made after one deliberate manual
visit; the order is in config/sources/simah.yml and saudi_exchange.yml.

RUNNING THIS

The functions are registered in scheduler/scheduler.py's DIRECT_JOB_MAPPING and
timed by config/scheduler.yml. Nothing starts them from this file.
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

from filelock import FileLock, Timeout as LockTimeout

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
#  overlap guard                                                               #
# --------------------------------------------------------------------------- #
#
# APScheduler's `max_instances=1` (set in scheduler.py) only stops ONE job from
# overlapping ITSELF — it does nothing for two different jobs. MHRSD's
# `Page crashed` on 2026-08-16 was memory contention between two separate
# monitor_* jobs' browser crawls running at once: the daily/weekly stagger in
# config/scheduler.yml is a schedule, not a guarantee, and CMA's crawl (up to
# 2h49m measured) can still be running when the next job's trigger fires.
#
# All four monitor_* jobs share this one lock because any of them can end up
# running a browser crawl (`_crawl_into_db` / `FormfillCrawler`), and it is
# concurrent BROWSER work, not concurrent jobs per se, that crashes a page.
#
# Decision: SKIP, not queue. These are recurring sweeps (daily or weekly) —
# the next trigger picks up whatever a skipped run would have found. Queueing
# risks pile-up instead: a slow CMA run queueing behind a stuck cheap_probes
# run, then next week's CMA queueing behind THAT, with no bound on how far
# behind it falls. A skip is visible in the log and cheap to recover from; a
# growing queue of stacked crawls is not.
_LOCK_PATH = REPO_ROOT / "output" / "monitor_jobs.lock"


def _run_exclusive(job_name: str, fn):
    """Run `fn()` only if no other monitor_* job currently holds the crawl
    lock. Returns fn()'s result, or a skip dict if the lock was busy.
    """
    _LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    lock = FileLock(str(_LOCK_PATH), timeout=0)
    try:
        with lock:
            return fn()
    except LockTimeout:
        msg = (f"{job_name} SKIPPED: another monitor_* job already holds "
               f"{_LOCK_PATH.name} (concurrent crawls crash a browser page, "
               f"see comment above _run_exclusive). Next scheduled run will "
               f"pick this up.")
        logger.warning(msg)
        return {"skipped": True, "reason": msg}

#: Sources whose site answers a cheap probe honestly. Measured 2026-08-15/16 —
#: every one of these returned 0 false `modified` on a second sweep once its
#: signal was configured (ZATCA and CMA needed `confirm: true`; ZATCA is here,
#: CMA is not, because confirming CMA costs a full page fetch per document).
#: MOH is NOT here — see CRAWL_AS_SIGNAL below, it used to be but the probe step
#: was pure overhead once the site's real API was found.
CHEAP_PROBE_SOURCES = [
    ("Ministry of Education", "Systems, Regulations and Policies"),
    ("Saudi Data and AI Authority (SDAIA)", "Laws and Regulations"),
    ("Anti-Money Laundering Permanent Committee (AML)", "Rules and Regulations"),
    ("Ministry of Human Resource and Social Development (MHRSD)",
     "Regulations and procedural guidelines"),
    ("Zakat, Tax and Customs Authority (ZATCA)", "Rules and Regulations"),
    # KDIPA, added 2026-09-08. ONE url, because config/sources/kdipa.yml
    # declares the single instrument instead of crawling for it -- so this pair
    # costs one request per sweep. Both halves are the same string on purpose;
    # see the entry in config/change_signals.yml for why.
    ("REGULATION GOVERNING COLLECTIVE INVESTMENT SCHEME JUNE 2013",
     "REGULATION GOVERNING COLLECTIVE INVESTMENT SCHEME JUNE 2013"),
    # MISA, added 2026-09-21. It was simply never listed: 89 rows stored, an
    # approved form (dynamic_crawler/hints/misa.laws.yml, which `_forms_for`
    # finds by its library.regulator), a probe entry in config/change_signals.yml
    # and a line in benchmarks/monitor_all.py -- everything except this pair.
    # Expect ~21 `unknown` on every sweep and do not chase them: 16 point at
    # laws.boe.gov.sa (TCP 443 times out) and 5 at mc.gov.sa (drops plain HTTP
    # clients). Measured 2026-08-15, see the MISA entry in change_signals.yml.
    ("Ministry of Investment (MISA)", "Laws"),
    # JUSTICE CANADA IS NOT HERE YET, AND THAT IS THE POINT. Its signal IS
    # `stored-inventory` (config/change_signals.yml has the measurements), so
    # this list is where it belongs once it is trusted — but this job is DAILY
    # and ENABLED, and a target it finds goes through `_crawl_into_db`, which
    # writes STRAIGHT TO MSSQL. Adding it before a person has read the workbook
    # would make the first scheduled run be the ingest.
    #
    # It runs as `monitor_justice_canada` below instead: the same sweep, on a
    # slot that ships `enabled: false`. AFTER the workbook is approved and
    # promoted, move it here as
    #     ("Department of Justice Canada (JUS)", "Consolidated Acts"),
    # and delete that job — do not leave both, or the source gets swept twice.
]

#: Regulator -> (crawler name, is_form) for the sources whose crawl IS the
#: signal. Kept here rather than derived, so adding one is a deliberate act.
#:
#: MOH joined this 2026-08-17. It used to be a CHEAP_PROBE_SOURCES entry —
#: probe each stored url, crawl only if something moved — but that assumed the
#: only way to read the site was a browser walk of the "Recent"/"Archived"
#: lists (`dynamic_crawler/hints/moh.rules_recent.yml` /
#: `moh.rules_archived.yml`, still in the repo and still correct, just no
#: longer on this path). The real listing page turns out to call a SharePoint
#: REST endpoint that returns all 83 documents, with each one's own
#: last-changed timestamp, in a single ~2 second request
#: (`crawler/moh_crawler.py`). That is already cheaper than a per-url probe
#: loop AND it already tells you what changed, so the probe step was pure
#: overhead — the crawl IS the signal here, same as MC and CMA, just fast
#: enough to run daily instead of weekly.
#:
#: MLCU joined 2026-08-17, and unlike the others it is here because every
#: cheaper option was measured and failed rather than because the host fights
#: us: no ETag, no Last-Modified, no sitemap lastmod, and its news page carries
#: neither dates nor document links. The measurements are the comment on its
#: config/change_signals.yml entry.
#:
#: ITS SCHEDULER SLOT IS `enabled: false` AND MUST STAY THAT WAY until a person
#: has read the workbook. This dict feeds `_crawl_into_db`, which writes
#: STRAIGHT TO MSSQL — turning MLCU on before the workbook is approved would
#: make the first scheduled run be the ingest, with nobody having read anything.
#: CBE joined 2026-08-18, and for the same reason MOH did: its circulars page is
#: a "Load more" pager that a crawl reads 4.5% of (18 of 396, reported `ok`),
#: while the page's own JavaScript calls /api/listing/circulars and returns all
#: 396 in ONE request — with a publication date, the regulator's own category,
#: and a Sitecore GUID per record. No probe can improve on that.
#:
#: CBE differs from MOH in one way that decides its cadence: its config holds
#: TWELVE sources, and eleven of them are browser crawls of the HTML sections.
#: `build_regulator_crawler` has no source filter, so a job gets all twelve or
#: none — which is why CBE is weekly like MC and CMA rather than daily like MOH.
#: If daily circulars are ever wanted, the upgrade is to split cbe.yml in two,
#: not to run eleven browser crawls every night.


#: RERA joined 2026-08-19, and it is here for a DIFFERENT reason from the others.
#: MC and CMA are here because a probe cannot work; RERA's probe works better than
#: almost any source we hold — 117 of 121 stored urls return both an ETag and a
#: Last-Modified, and eight fetched twice 0.4s apart were 8/8 identical.
#:
#: It is here because a probe answers the wrong question. RERA partitions its
#: circulars BY YEAR, one page per year, and a new year is a NEW PAGE
#: (Circulars-issued-in-2026 is a 404 today). A probe re-reads urls we already
#: store, so it can report a silent replacement but can never see a new circular
#: or a new year page. RERA published two circulars in 2025, so the case a probe
#: covers is nearly hypothetical and the case it cannot cover is the whole point.

#: Bahrain Bourse joined 2026-08-20, for the same reason MOH and CBE's
#: circulars did: the Legal Framework accordion is entirely client-rendered
#: (a plain fetch of the page contains none of it) but the page's own JS calls
#: one API, GetFaq, which returns all seven sections — Laws, Rules &
#: Regulations, Resolutions, Guidelines, Circulars, CBB Rules & Regulations,
#: Consultation — in a single ~20 KB request. No probe can improve on that.
#: See crawler/bahrain_bourse_crawler.py for the double-encoding this API
#: requires; doc_path puts the section name in the folder tree, matching the
#: site's own accordion.
#:
#: ITS SCHEDULER SLOT IS `enabled: false` AND MUST STAY THAT WAY until a
#: person has read the workbook, same as MLCU and CBE were shipped.
CRAWL_AS_SIGNAL = {
    "Ministry of Commerce": ("mc", False),
    "Capital Market Authority (CMA)": ("cma", False),
    "Ministry of Health": ("moh", False),
    "Egyptian Anti-Money Laundering and Counter-Terrorism Financing Unit (MLCU)":
        ("mlcu", False),
    "Central Bank of Egypt (CBE)": ("cbe", False),
    "Bahrain Bourse (BHB)": ("bahrain_bourse", False),
    # Migrated off the bespoke cbb_monitoring job 2026-08-20. The Thomson Reuters
    # revision feed is the cheaper signal and should front this — see monitor_cbb.
    "Central Bank of Bahrain": ("cbb", False),

    # ---- Bahrain, added by abeeraslam 2026-08-25 ----------------------- #
    "Real Estate Regulatory Authority (RERA)": ("rera", False),
    "Social Insurance Organisation (SIO)": ("sio", False),
    "Legislation and Legal Opinion Commission (LLOC)": ("lloc", False),
    # PDPA joined 2026-08-31. The cheapest entry on this list by some distance:
    # both its sources are max_pages: 1, so the whole regulator is TWO page
    # loads. Its 60 articles are one page's accordion panels and its 20 executive
    # decisions are one page's links. See config/change_signals.yml for why
    # neither stored-inventory nor snapshot-articles is right despite both being
    # technically available.
    "Personal Data Protection Authority (PDPA)": ("pdpa", False),
    # MOIC joined 2026-09-01, and unusually the probe is the EXPENSIVE option: a
    # stored-inventory sweep is 90 requests against 11 page loads for the whole
    # regulator, and it cannot see a new form category, which is the thing
    # moic.yml's discovering Forms source exists to catch. See
    # config/change_signals.yml for the four alternatives and why each was ruled
    # out.
    "Ministry of Industry and Commerce (MOIC)": ("moic", False),
    # CBJ joined 2026-09-16. Ten sources, all `max_pages: 1`, so the whole
    # regulator is TEN page loads against 376 probes for a stored-inventory
    # sweep -- and that sweep could not see a new circular, which on this
    # regulator is the main event. config/change_signals.yml carries the
    # measurement for all four alternatives, including why stored-inventory is
    # ruled out on evidence rather than on availability: it genuinely works here.
    "Central Bank of Jordan (CBJ)": ("cbj", False),
    # CBI joined 2026-09-23. Four page loads for 26 rows across two sections --
    # the cheapest entry on this list after PDPA. It is here not merely because
    # the crawl is cheapest but because NOTHING ELSE CAN RUN: the sweep probes
    # with `requests`, and www.cbi.ir refuses `requests` with an HTTP 200
    # challenge, so a stored-inventory probe would answer `unknown` for all 26
    # rows and read as a site that never changes. config/change_signals.yml
    # carries that measurement and the three other signals ruled out.
    #
    # THIS JOB NEEDS A REAL BROWSER ON A DESKTOP SESSION -- see monitor_cbi.
    "Central Bank of Iran (CBI)": ("cbi", False),
    # CBK Kenya joined 2026-10-30 -- two listings plus one HEAD per file, plain
    # requests. See the change_signals.yml entries.
    "Central Bank of Kenya (CBK)": ("cbk_ke", False),
    # KDA (Pakistan) joined 2026-12-17 -- one GET, one filter POST and one HEAD
    # per file for each of three listings, ~37 plain requests. The listing page
    # carries no change stamp; the files do, and they are in each row's hash.
    # See the change_signals.yml entries.
    "Karachi Development Authority (KDA)": ("kda", False),
    # CDA (Pakistan) joined 2026-12-20 -- one GET per page and one HEAD per file
    # for each of three pages, plus the Details pages of cut notice titles, and
    # a download only for files not in the text cache. Pages carry no change
    # stamp; file sizes are in each row's hash. See change_signals.yml.
    "Capital Development Authority Islamabad (CDA)": ("cda", False),
    # LDA (Pakistan) joined 2026-12-22 -- four GETs to find the Documents list
    # and one GET per kept file. The files carry no change stamp; each row's
    # hash has the file's sha256. See change_signals.yml.
    "Lahore Development Authority (LDA)": ("lda", False),
    # KMC (Pakistan) joined 2026-12-22 -- one GET per page, one HEAD per file;
    # a download only for files not in the text cache. See change_signals.yml.
    "Karachi Metropolitan Corporation (KMC)": ("kmc", False),
    # FOP (Pakistan) joined 2026-12-22 -- three page GETs and a ranged GET per
    # file (HEAD answers 500); a download only for files not in the text cache.
    "Federal Ombudsman of Pakistan (FOP)": ("fop", False),
    # MOLJ (Pakistan) joined 2026-12-23 -- three listings, a GET per law page and
    # a ranged GET per PDF (HEAD answers 500); a download only for PDFs not in
    # the text cache.
    "Ministry of Law and Justice (MOLJ)": ("molj", False),
    # BMP (Pakistan) joined 2026-12-23 -- one page GET and a ranged GET per
    # file; a download only for files not in the text cache.
    "Banking Mohtasib of Pakistan (BMP)": ("bmp", False),
    # PLAT (Pakistan) joined 2026-12-23 -- per province one page GET and a
    # ranged GET (Sindh's file in full); a download only for files not in the
    # text cache.
    "Provincial Labour Appellate Tribunals (PLAT)": ("plat", False),
    # PECA (Pakistan) joined 2026-12-24 -- per Act one page GET and a ranged
    # GET; a download only for files not in the text cache.
    "Prevention of Electronic Crime (PECA)": ("peca", False),
    # NACTA (Pakistan) joined 2026-12-24 -- per section the home page, its
    # dropdown's pages and a ranged GET per file; a download only for files
    # not in the text cache.
    "National Counter Terrorism Authority (NACTA)": ("nacta", False),
    #: EDB joined 2026-08-19. Every cheaper signal was measured and ruled out —
    #: no ETag, no Last-Modified, no sitemap or robots.txt (both 404), no 304 on
    #: a conditional GET, and a HEAD that returns no Content-Length at all. Full
    #: measurements on the change_signals.yml entry.
    "Bahrain Economic Development Board (EDB)": ("edb", False),
    #: MLSD joined 2026-08-20. No ETag or Last-Modified anywhere, no robots.txt
    #: or sitemap (both 404). Content-Length IS returned on every PDF, but
    #: `dynamic_crawler/fingerprint.py` reads only ETag then Last-Modified, so a
    #: probe would report zero changes forever rather than none. Full
    #: measurements on the change_signals.yml entry.
    "Ministry of Labour and Social Development (MLSD)": ("mlsd", False),
    #: LMRA joined 2026-08-20. No ETag; Last-Modified only on the static files
    #: under /files/cms/, which back 3 of its 46 documents — not enough to carry
    #: a probe. No robots.txt or sitemap (both 404), and the listings badge a
    #: POSTING date, not the instrument's.
    "Labour Market Regulatory Authority (LMRA)": ("lmra", False),
    #: NBR joined 2026-08-31, and it is the rare case where a cheap signal EXISTS
    #: and is still refused. Every S3 object behind its documents carries an ETag
    #: and a Last-Modified — but reaching them needs document_url to be the S3
    #: url, whose key is a Laravel upload hash that ROTATES when a file is
    #: replaced. That breaks the version chain, and the sweep would then go on
    #: probing the orphaned old key and report `unchanged` forever. Full
    #: measurements on the change_signals.yml entry.
    "National Bureau for Revenue (NBR)": ("nbr", False),

    # ---- Qatar, onboarded 2026-09-17 ----------------------------------- #
    "Qatar Central Bank (QCB)": ("qcb", False),

    # ---- Saudi Arabia, NCA onboarded 2026-09-24/25 ---------------------- #
    #: The whole regulator is ~5 page loads (3 plain GETs, one CMS API call,
    #: two generic browser pages) plus 35 one-byte file-size probes, and the
    #: crawl sees a NEW card or heading, which no probe over stored rows can.
    #: The sitemap is useless (every <lastmod> is the build time). Full
    #: measurements on its config/change_signals.yml entry.
    "National Cybersecurity Authority (NCA)": ("nca", False),

    # ---- United States, FEMA onboarded 2026-09-29 ----------------------- #
    #: THE WHOLE REGULATOR IS ONE PAGE LOAD. fema.yml sets max_pages: 5, but only
    #: the seed is in scope under `scope: prefix`, and three consecutive runs
    #: (2026-09-28 17:09, 2026-09-29 09:38, 11:19) each reported n_pages: 1,
    #: blocked_pages: 0, errors: 0. A stored-inventory sweep would be 13 requests
    #: against that one -- the MOIC (90 vs 11) and CBJ (376 vs 10) inversion
    #: again -- and the only validator measurement we have came back
    #: `url|title (WEAK - no server stamp)`, which cannot tell "no header" from
    #: "refused" on a host that has already answered us with an Akamai 403.
    #:
    #: THE PAGE'S TEXT HASH IS THE ONLY THING IN THIS SOURCE THAT DETECTS AN
    #: EDIT. Its 11 crawled file rows are `document_url | title`, so every change
    #: the library can see -- prose edited, a statute link added, removed or
    #: re-pointed, the "Last updated" date moving -- moves that one hash, and a
    #: probe would see strictly less. Full measurements on the change_signals.yml
    #: entry.
    "Federal Emergency Management Agency (FEMA)": ("fema", False),
    #: FFIEC joined 2026-09-29. ONE page load: max_pages is 20 but `scope:
    #: prefix` on /resources/cybersecurity-awareness has nothing below it, and
    #: the run reported n_pages: 1, n_documents: 8, blocked_pages: 0. A probe
    #: would be 9 requests and could never see a NEW statement added to the page,
    #: which on a resources listing is the main event. Unlike FEMA, the crawl
    #: here needs a real browser — a refused run reports `zero`, not `blocked`.
    #: Full measurements on the change_signals.yml entry.
    "Federal Financial Institutions Examination Council (FFIEC)": ("ffiec", False),
    #: FINCEN joined 2026-09-29. ONE page load, on a host that answers a plain GET
    #: with 200 from nginx — no challenge, no JS. A stored-inventory sweep would be
    #: 3 requests AND blind to the only row that can detect an edit: measured
    #: through version_token, both pdfs return a stable last-modified+length but
    #: THE PAGE RETURNS NO TOKEN AT ALL, and the page is the document. Full
    #: measurements on the change_signals.yml entry.
    "Financial Crimes Enforcement Network (FINCEN)": ("fincen", False),
    #: FDIC joined 2026-09-30. ONE page load on a host that answers a plain GET,
    #: so a stored-inventory sweep was genuinely available here and was measured
    #: before being ruled out. version_token over the three stored urls returned
    #: a stable last-modified+length for both pdfs and, for THE PAGE, an ETag
    #: that is the CURRENT TIME — 1790753931-gzip at 07:38:51 UTC and
    #: 1790760482-gzip at 09:28:02 UTC, with the page's own "Last Updated"
    #: unchanged at August 2025 throughout. A probe would report `modified` on
    #: every sweep: the CMA false-change pattern, on a different host. Full
    #: measurements on the change_signals.yml entry.
    "Federal Deposit Insurance Corporation (FDIC)": ("fdic", False),
    #: DODD-FRANK joined 2026-10-05, and it is the first US source where a cheap
    #: probe was not weighed and rejected but found to be IMPOSSIBLE. version_token
    #: returns ('', 'probe-failed'); the same request by hand is HTTP 403 with
    #: Server: cloudflare and CF-Mitigated: challenge, no ETag and no
    #: Last-Modified. robots.txt answers 200 from the same address and names no
    #: sitemap, so there is no second cheap question either. The crawl passes the
    #: challenge where a probe cannot — one page load, 1 row. Full measurements on
    #: the change_signals.yml entry, including the two safety checks that a
    #: ONE-ROW source needs and the count gate does not provide.
    "Dodd-Frank Wall Street Reform and Consumer Protection Act": ("dfa", False),
    #: DFPI joined 2026-10-08, and it is the SECOND US source where a cheap probe
    #: is impossible rather than merely expensive — Dodd-Frank was the first, and
    #: this is the same Cloudflare managed challenge on a much larger source.
    #: version_token, two passes over four urls spanning both page types:
    #:
    #:     the index page                 ('', 'probe-failed')   both passes
    #:     a law page                     ('', 'probe-failed')   both passes
    #:     a stored PDF (wp-content)      ('', 'probe-failed')   both passes
    #:     another stored PDF             ('', 'probe-failed')   both passes
    #:     an OFF-HOST url (oal.ca.gov)   last-modified, stable
    #:
    #: the off-host row being the control: the probe code works, the host refuses
    #: it. So `stored-inventory` would be 564 requests that all fail, and it is
    #: ruled out on evidence rather than on preference.
    #:
    #: THIS IS THE MOST EXPENSIVE JOB ON THIS DICT, and uniquely it needs a
    #: VISIBLE BROWSER WINDOW: headless is refused even with a profile that has
    #: already cleared the challenge. 27 page loads, ~55 seconds. Full
    #: measurements on the change_signals.yml entry.
    "Department of Financial Protection and Innovation (DFPI)": ("dfpi", False),

    #: OCC -- THREE SOURCES IN ONE CRAWL, and the cheapest crawl on this dict.
    #:
    #: `crawl` because every cheaper question was measured on 2026-10-12 and
    #: each one fails; the full workings are on the config/change_signals.yml
    #: entry. The short version, and the half that is easy to get wrong:
    #:
    #:   stored-inventory  HEAD on the subtopic pages returns NEITHER ETag nor
    #:                     Last-Modified. The static PDFs carry both, so a probe
    #:                     would watch the FILES and be blind to the PAGES that
    #:                     list them -- and the event that matters here is a
    #:                     subtopic page gaining or losing a link.
    #:
    #:   sitemap           EXISTS, PARSES, CLEARS `assess` -- and is stale
    #:                     anyway. www.occ.gov/sitemap.xml is a flat <urlset>,
    #:                     15,283 urls, every one with a <lastmod>, 91.4%
    #:                     overlap with our rows. But Financial Technology is
    #:                     listed lastmod 2024-04-17 while its HTML links news
    #:                     releases from 2025 AND 2026. A stale token reports
    #:                     "unchanged" while the regulator publishes, and
    #:                     `confirm: true` cannot reach it -- confirm only
    #:                     re-checks rows the signal has ALREADY flagged.
    #:
    #: 26 HTTP requests, ~30 seconds: 3 sitemap fetches and the 23 subtopic
    #: pages, one row each. All 23 are PAGE rows, so all 23 hash visible text
    #: and none sits on `url|title` -- which is a property of the SHAPE (no file
    #: rows at all) rather than a better fingerprint than its neighbours use.
    #: Plain `requests`, 200 on the first try: no browser, no challenge, no
    #: profile, so unlike the DFPI line this one is safe on a headless box. The
    #: cheapest job on this dict by a wide margin.
    "Office of the Comptroller of the Currency (OCC)": ("occ", False),

    #: HHS joined 2026-10-13 -- the "Explore Laws and Regulations" block, ten
    #: sections, ~6,040 rows (5,840 Guidance Portal items). `crawl` because
    #: www.hhs.gov answers a plain client with Akamai's 403. The monitor reads
    #: the whole guidance listing but reuses kept detail pages
    #: (HHS_DETAIL_REFRESH_DAYS), about an hour; like DFPI it needs a VISIBLE
    #: BROWSER. Full measurements on the change_signals.yml entry.
    "Department of Health and Human Services (HHS)": ("hhs", False),

    #: NCUA joined 2026-10-19 -- the UDAAP chapter, ONE page row. `crawl`
    #: because the page's Last-Modified/ETag are Drupal's cache build time
    #: (06:04 today against the page's own "Last modified on 06/18/26"), so a
    #: probe would report it modified nearly every week. One page load; plain
    #: requests reach the host, so no visible browser is needed. Full
    #: measurements on the change_signals.yml entry.
    "National Credit Union Administration (NCUA)": ("ncua", False),

    #: CFPB joined 2026-10-22 -- Interactive Bureau Regulations, one source per
    #: regulation (1026 Regulation Z, 1030 Regulation DD), ~176 page rows.
    #: `crawl` because www.consumerfinance.gov answers a plain client with
    #: Akamai's 403. Headless Chrome is NOT refused (measured 2026-10-22), so
    #: unlike DFPI and HHS it needs no desktop. Full measurements on the
    #: change_signals.yml entries.
    "Consumer Financial Protection Bureau (CFPB)": ("cfpb", False),

    #: FRRS joined 2026-10-27 -- Regulations H, BB, X and DD, one page row
    #: each, four plain GETs. See the change_signals.yml entries.
    "Federal Reserve Regulatory Services (FRRS)": ("frrs", False),
}


# --------------------------------------------------------------------------- #
#  plumbing                                                                    #
# --------------------------------------------------------------------------- #

def _repo():
    """An MSSQLRepository from .env. Direct writes, no workbook."""
    from dotenv import load_dotenv
    from storage.mssql_repo import MSSQLRepository
    load_dotenv(REPO_ROOT / ".env", override=True)
    return MSSQLRepository({
        "server": os.getenv("MSSQL_SERVER"),
        "database": os.getenv("MSSQL_DATABASE"),
        "username": os.getenv("MSSQL_USERNAME"),
        "password": os.getenv("MSSQL_PASSWORD"),
        "driver": os.getenv("MSSQL_DRIVER", "{ODBC Driver 17 for SQL Server}"),
    })


def _run(cmd, timeout):
    """A child process, decoded as utf-8.

    `text=True` alone decodes with the LOCALE encoding — cp1252 on this machine —
    and every report here carries Arabic titles. A finished CMA sweep was once
    reported as FAILED for exactly that reason, after 600 seconds of real work.
    """
    t0 = time.time()
    p = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=timeout)
    return p, time.time() - t0


def _sweep(regulator: str, source: str, targets_file: Path, timeout=1800) -> dict:
    """One source's change sweep. Returns the report, or {} if it failed."""
    cmd = [sys.executable, "-B", "-m", "dynamic_crawler.cli.sweep",
           "--signal", _signal_for(regulator, source), "--regulator", regulator,
           "--source", source, "--with-db", "--targets", str(targets_file)]
    try:
        p, dt = _run(cmd, timeout)
        rep = json.loads(p.stdout[p.stdout.index("{"):])
        rep["_seconds"] = round(dt, 1)
        return rep
    except Exception as e:                       # noqa: BLE001 — logged, not raised
        logger.error("sweep failed for %s/%s: %s", regulator, source, str(e)[:200])
        return {}


def _signal_for(regulator: str, source: str) -> str:
    """Which signal this source uses — from config, never hardcoded.

    config/change_signals.yml already describes a source's monitoring (MHRSD's
    sitemap, AML's confirm), so the CHOICE of signal belongs there too.
    """
    import yaml
    cfg = yaml.safe_load(
        (REPO_ROOT / "config" / "change_signals.yml").read_text(encoding="utf-8"))
    for src in (cfg.get("sources") or []):
        if (src.get("regulator") == regulator
                and src.get("source_system") == source):
            return src.get("signal") or "stored-inventory"
    return "stored-inventory"


def build_crawler(name: str, is_form: bool, only_urls=None,
                  only_sources=None):
    """(crawler, regulator) for a form name or a source-config name.

    PUBLIC because `tools/workbook.py` needs the identical crawler in order to
    export to a workbook instead of the database. A second copy of this would
    drift — the workbook and the direct-write path would quietly crawl different
    things, and the workbook you approved would not be what the database got.
    """
    if is_form:
        from dynamic_crawler.formfill.pipeline import FormfillCrawler
        from dynamic_crawler.formfill.schema import load_hints
        path = REPO_ROOT / "dynamic_crawler" / "hints" / f"{name}.yml"
        lib = (load_hints(str(path)).get("library") or {})
        regulator = lib.get("regulator") or name
        return FormfillCrawler(str(path),
                               regulator=regulator,
                               source_system=lib.get("source_system") or name,
                               require_approved=False,
                               only_urls=only_urls), regulator

    import yaml
    from crawler.generic_crawler_wrapper import build_regulator_crawler
    cfg = yaml.safe_load(
        (REPO_ROOT / "config" / "sources" / f"{name}.yml").read_text(
            encoding="utf-8")) or {}
    # only_sources runs SOME of a regulator's sources -- LLOC's nightly job
    # wants its 40-second "Latest Legislation" window, not the 2,838-second
    # classification walk. See build_regulator_crawler for when narrowing is
    # safe: never where the narrowed sources share a source_system with the
    # ones left out.
    return (build_regulator_crawler(cfg, only_sources=only_sources),
            cfg.get("regulator", name.upper()))


def _crawl_into_db(name: str, is_form: bool, only_urls=None, timeout=14400,
                   only_sources=None) -> dict:
    """Crawl a source and write what it finds straight to MSSQL.

    The orchestrator classifies each document new / modified / unchanged against
    the stored rows, versions what changed, and builds the folder tree. `status`
    is left empty by `_set_status` — a person decides that.

    analyse=True: every new/modified document with usable text is also run through
    the requirement/activity LLM analyzers in this same call, so a monitoring
    trigger produces analysed requirements without a second POST /analysis/trigger
    call. This is a deliberate cost/latency trade: a run with many new or modified
    documents now also pays the LLM time and token cost of analysing all of them,
    with no review gate in between. If that trade stops being wanted, flip this
    back to False and drive analysis from POST /analysis/trigger/run/{run_id}
    (or /analysis/trigger) instead -- the orchestrator does not otherwise care
    which path calls it.
    """
    from processor.downloader import Downloader
    from orchestrator.orchestrator import Orchestrator

    crawler, regulator = build_crawler(name, is_form, only_urls,
                                       only_sources=only_sources)
    orch = Orchestrator(crawler=crawler, repo=_repo(), downloader=Downloader(),
                        source_name=regulator, analyse=True)
    t0 = time.time()
    result = orch.run_for_regulator(regulator) or {}
    result["_seconds"] = round(time.time() - t0, 1)
    return result


# --------------------------------------------------------------------------- #
#  the jobs                                                                    #
# --------------------------------------------------------------------------- #

def monitor_cheap_probes() -> dict:
    """DAILY. Probe every source whose site answers honestly, crawl what moved.

    One HTTP request per stored document, about a minute for all six sources.
    A source with nothing changed costs exactly that and no crawl — which is the
    whole point of probing before crawling.
    """
    return _run_exclusive("monitor_cheap_probes", _monitor_cheap_probes_impl)


def _monitor_cheap_probes_impl() -> dict:
    out = {}
    state = REPO_ROOT / "output" / "monitor_targets"
    state.mkdir(parents=True, exist_ok=True)
    for regulator, source in CHEAP_PROBE_SOURCES:
        tf = state / ("".join(c if c.isalnum() else "_" for c in regulator)[:60]
                      + ".txt")
        rep = _sweep(regulator, source, tf)
        counts = rep.get("counts", {})
        targets = [l.strip() for l in
                   (tf.read_text(encoding="utf-8").splitlines()
                    if tf.exists() else []) if l.strip()]
        entry = {"counts": counts, "targets": len(targets),
                 "seconds": rep.get("_seconds")}
        # A crawl only when something actually moved. `new` on a detect-only
        # sweep means "first time this was swept", not a new document, so it
        # must NOT pull a crawl — that would re-read the whole source on its
        # first run.
        if targets:
            forms = _forms_for(regulator)
            if forms:
                # A regulator can have MORE THAN ONE form sharing one
                # (regulator, source_system) pair -- MOH (recent/archived) and
                # ZATCA (5 sub-forms) both do, and the sweep above probes them
                # as one source, so `targets` can mix urls from any of them.
                # Picking just the first form (the old behaviour) silently
                # dropped every target that belonged to a different form: that
                # form's own listing never contains another form's urls, so
                # `only_urls` would find nothing and the change went
                # unrecrawled with no error. Every matching form gets the same
                # target list instead; each one only opens the urls it
                # actually finds in its own listing, so this is safe even when
                # most targets belong to a sibling form.
                entry["crawl"] = {
                    f: _crawl_into_db(f, True, only_urls=targets) for f in forms
                }
            else:
                # KDIPA (joined 2026-09-08) is not a dynamic_crawler/hints form
                # at all -- it is a config/sources/kdipa.yml regulator, declared
                # as its single instrument rather than crawled for. `_forms_for`
                # only ever finds hints-based crawlers, so before this branch a
                # detected KDIPA change fell straight to "no crawler mapped" and
                # was never re-crawled. `_config_source_for` is the equivalent
                # lookup for that other crawler kind.
                src = _config_source_for(regulator)
                if src:
                    # only_urls is not forwarded to the generic config-source
                    # crawler (see build_crawler) -- harmless here since KDIPA's
                    # source is already a single instrument, so a full re-crawl
                    # of it IS the targeted re-crawl.
                    entry["crawl"] = {src: _crawl_into_db(src, False)}
                else:
                    entry["crawl"] = {"skipped": "no crawler mapped"}
        out[regulator] = entry
        logger.info("%s: %s", regulator, entry)

    # MOH: no probe-then-crawl here. The crawl (crawler/moh_crawler.py, via
    # CRAWL_AS_SIGNAL) reads the site's own SharePoint API directly -- ~2
    # seconds for all 83 documents, cheaper than probing each one individually,
    # and each document carries its own change timestamp so the orchestrator's
    # new/modified/unchanged classification against the DB already does what
    # the probe step exists to do for the other five sources. Direct, every day.
    moh_rep = _crawl_into_db("moh", False)
    out["Ministry of Health"] = moh_rep
    logger.info("Ministry of Health: %s", moh_rep)

    return out

def monitor_sama() -> dict:
    """DAILY. SAMA's own revision page: one request instead of 6,101 probes.

    Also the only signal here that DISCOVERS — an entry matching nothing we hold
    is a document missing from the library, which a stored-inventory probe can
    never report because it only re-reads rows we already have.
    """
    return _run_exclusive("monitor_sama", _monitor_sama_impl)


def _monitor_sama_impl() -> dict:
    state = REPO_ROOT / "output" / "monitor_targets"
    state.mkdir(parents=True, exist_ok=True)
    tf = state / "SAMA.txt"
    rep = _sweep("Saudi Arabian Monetary Authority (SAMA)", "SAMA RULEBOOK", tf)
    out = {"counts": rep.get("counts", {}), "feed": rep.get("feed", {}),
           "seconds": rep.get("_seconds")}
    # Documents the feed named that the library does not hold.
    if (rep.get("feed") or {}).get("not_in_library"):
        p, dt = _run([sys.executable, "-B", "benchmarks/sama_feed_ingest.py"], 3600)
        out["discovery"] = {"rc": p.returncode, "seconds": round(dt, 1)}
    logger.info("SAMA: %s", out)
    return out


def monitor_mc() -> dict:
    """WEEKLY. The crawl is the signal — mc.gov.sa refuses plain HTTP clients.

    Measured 2026-08-15: requests.get is reset on every url, while a headless
    Chromium gets 200 on the same ones. So a probe can only ever answer
    `unknown` here, and re-crawling is the only way to see a change.
    """
    return _run_exclusive("monitor_mc", _monitor_mc_impl)


def _monitor_mc_impl() -> dict:
    res = _crawl_into_db("mc", False, timeout=5400)
    logger.info("Ministry of Commerce: %s", res)
    return res


def monitor_mlcu() -> dict:
    """WEEKLY, AND OFF. The crawl is the signal because nothing cheaper exists.

    Measured 2026-08-17: no ETag, no Last-Modified, no sitemap lastmod, and the
    `3145 اخبار` news page carries no dates and no document links, so it cannot
    say which instrument moved. Full measurements on the change_signals.yml entry.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook — this
    path writes straight to MSSQL, and MLCU has never been reviewed.
    """
    return _run_exclusive("monitor_mlcu", _monitor_mlcu_impl)


def _monitor_mlcu_impl() -> dict:
    # Five section pages plus 24 PDFs, serial. Small enough that a probe would
    # have saved almost nothing even if one had been possible.
    res = _crawl_into_db("mlcu", False, timeout=5400)
    logger.info("MLCU: %s", res)
    return res


def monitor_cma() -> dict:
    """WEEKLY. The crawl is the signal, and it must NOT walk the whole history.

    CMA cannot be probed (its Last-Modified is the current time) and cannot be
    confirmed at scale (a confirm is a full page fetch and the host throttles
    after ~60 of 1,979).

    THE ANNOUNCEMENTS TAB IS THE TRAP. It is 3,299 items over 550 pages, and a
    full walk measured 2h49m on 2026-08-16 and still came back with 300 of the
    1,053 announcements we already hold — reported as a clean run. A short crawl
    is worse than none here: the 753 it missed would be ruled `disappeared` and
    become withdrawal proposals.

    Announcements are ordered NEWEST FIRST, so monitoring does not need the
    history at all — only back as far as the newest one already stored. That is
    what `since_days` on the announcements tab is for
    (site_runners/cma_laws.py); it is currently None for the one-off backfill and
    MUST be a small window here. Set CMA_SINCE_DAYS to control it.
    """
    return _run_exclusive("monitor_cma", _monitor_cma_impl)


def _monitor_cma_impl() -> dict:
    days = os.getenv("CMA_SINCE_DAYS", "30")
    os.environ["CMA_SINCE_DAYS"] = days      # read by the CMA runner
    res = _crawl_into_db("cma", False, timeout=14400)
    res["announcements_window_days"] = days
    logger.info("CMA: %s", res)
    return res


def monitor_cbe() -> dict:
    """WEEKLY. Twelve sources: the circulars API, plus eleven section crawls.

    THE CIRCULARS HALF IS THE CHEAP, HONEST SIGNAL and it also DISCOVERS.
    `crawler/cbe_crawler.py` reads /api/listing/circulars in one request and gets
    all 396 with a publication date and a Sitecore GUID each, so the orchestrator's
    new/modified/unchanged classification against the DB already does everything a
    probe step would. It refuses to return a partial inventory rather than let a
    short list read downstream as documents having disappeared.

    THE OTHER ELEVEN ARE BROWSER CRAWLS, which is what makes this weekly. Measured
    2026-08-18 over the nine sections then configured: 100 pages, 152 documents.
    `Regulations Book` is the big one at 143 sitemap urls and is capped at 250.

    WHY THE PACING MATTERS HERE MORE THAN USUAL. cbe.org.eg runs bot protection —
    it already refuses `urllib` outright and answers HEAD with 403. Both hosts in
    `skip_hosts` were blocked by automated access from this address, and SIMAH's
    note records that it was "triggered by repeated iteration, not volume".
    Eleven prefix crawls is real iteration. Weekly, and never in a retry loop.

    A SHORT CRAWL IS THE DANGER, not a slow one — the CMA lesson. A section that
    hits its page cap or times out returns fewer documents than are stored, and
    absent documents are ruled `disappeared`. The orchestrator's completeness gate
    is what stands between that and a withdrawal proposal, and it is keyed per
    source, which is exactly why cbe.yml splits the sections rather than crawling
    /en/laws-regulations as one. Give this job room rather than a tight timeout.
    """
    return _run_exclusive("monitor_cbe", _monitor_cbe_impl)


def _monitor_cbe_impl() -> dict:
    # 10800s = 3 hours. Deliberately generous: CMA's job was killed at 5400s
    # after real work and produced nothing, and a killed run is worse than a slow
    # one because it looks like a source that returned nothing.
    res = _crawl_into_db("cbe", False, timeout=10800)
    logger.info("Central Bank of Egypt: %s", res)
    return res


def monitor_bahrain_bourse() -> dict:
    """WEEKLY, AND OFF. The crawl is the signal, and it is cheap.

    crawler/bahrain_bourse_crawler.py reads the site's own GetFaq API in one
    ~20 KB request and gets all seven Legal Framework sections — Laws, Rules &
    Regulations, Resolutions, Guidelines, Circulars, CBB Rules & Regulations,
    Consultation — so the orchestrator's new/modified/unchanged classification
    against the DB already does everything a probe step would. It refuses to
    return a partial inventory (fewer than MIN_EXPECTED_DOCS, or fewer
    sections than MIN_EXPECTED_SECTIONS) rather than let a short read appear
    downstream as documents having disappeared.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook —
    this path writes straight to MSSQL, and Bahrain Bourse has never been
    reviewed. Also: Bahrain Bourse is an exchange, and the last exchange this
    project crawled (saudiexchange.sa) was permanently blocked within two
    hours of ordinary automated access. See docs/HANDOFF_bahrain_bourse.md
    before turning this on or re-measuring anything by hand.
    """
    return _run_exclusive("monitor_bahrain_bourse", _monitor_bahrain_bourse_impl)


def _monitor_bahrain_bourse_impl() -> dict:
    # 5400s = 1.5h, matching MLCU's slot: a similarly small document count (86
    # vs MLCU's 24 PDFs + 5 pages) with OCR on any new/changed PDF.
    res = _crawl_into_db("bahrain_bourse", False, timeout=5400)
    logger.info("Bahrain Bourse: %s", res)
    return res


def monitor_cbb() -> dict:
    """WEEKLY, AND OFF. Seven sources, migrated onto the config flow 2026-08-20.

    THIS REPLACES `cbb_monitoring`, which is retired. That job ran the bespoke
    crawler/cbb_monitoring_crawler.py straight into MSSQL with no workbook step
    and no completeness gate, and it was the only monitoring job in the repo left
    `enabled: true`. MEASURED 2026-08-20 before the migration: 0 CBB rows in the
    database, 0 `CBB-*` source_systems, 0 CBB entries in run_history. A job that
    has been enabled and has never produced a row is not monitoring anything, and
    nothing about its output said so.

    THE REAL SIGNAL IS A NATIVE REVISION FEED, and it should be wired here rather
    than re-crawling seven sections blind:

        https://cbben.thomsonreuters.com/view-revision-updates

    the regulator's own "what changed in this date range" page, already read by
    site_runners/cbb_updates.py. SAMA runs on the SAME Thomson Reuters platform
    with the same endpoint (dynamic_crawler/sama_feed_signal.py) — two regulators,
    one pattern, and the best class of signal in the repo: no probing, no stale
    stamp to be fooled by.

    IT CANNOT SEE DELETIONS. A withdrawn document stops appearing rather than
    saying it went; absence is only visible to a full crawl. So the feed makes the
    crawl RARE, not unnecessary, and `disappeared` still comes from the crawl.

    WHY IT STAYS OFF: two reasons, and the second outlives the first.
      1. Nobody has read a CBB workbook. This path writes straight to MSSQL.
      2. Every monitor job lives in DIRECT_JOB_MAPPING, and the scheduler defaults
         to EXECUTION_MODE=API, which reads API_JOB_MAPPING — where no monitor job
         exists and no endpoint backs one. Enabling this today logs
         "No function mapped for job" and does nothing. Unresolved repo-wide.
    """
    return _run_exclusive("monitor_cbb", _monitor_cbb_impl)


def _cbb_db_state():
    """(regulator, [(source name, source_system)], {source_system: last write date}).
    Raises if the database cannot be read."""
    import yaml
    cfg = yaml.safe_load((REPO_ROOT / "config" / "sources" / "cbb.yml").read_text(encoding="utf-8"))
    declared = [(s["name"], s["init_kwargs"]["source_system"]) for s in cfg.get("sources") or []]
    conn = _repo()._get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT source_system, CONVERT(varchar(10), MAX(updated_at), 23) "
                    "FROM regulations WHERE regulator = ? GROUP BY source_system",
                    cfg["regulator"])
        latest = {r[0]: r[1] for r in cur.fetchall()}
    finally:
        conn.close()
    return cfg["regulator"], declared, latest


def _seed_cbb_feed_state(feed) -> dict:
    """Start the feed gate from what the database already holds, so a database that
    already has CBB does not need a multi-hour crawl just to learn a date.

    The date is the EARLIEST last-write across the configured sources that HAVE rows --
    the oldest one sets how far back the feed must be read. It is a lower bound: a crawl
    that changed nothing writes nothing, so the true crawl date can only be later.
    Sources with no rows are not part of the date; the job crawls those on their own
    (see _monitor_cbb_impl). With no rows at all nothing is seeded and the first run
    crawls everything.
    """
    try:
        _, declared, latest = _cbb_db_state()
    except Exception as e:
        logger.warning("CBB feed state not seeded from the database: %s", e)
        return {}
    have = [latest[ss] for _, ss in declared if latest.get(ss)]
    if not have:
        logger.info("CBB feed state not seeded: the database holds no CBB rows")
        return {}
    st = {"last_full_crawl": min(have), "seeded_from": "database"}
    feed.save_state(st)
    logger.info("CBB feed state seeded from the database: last full crawl %s", st["last_full_crawl"])
    return st


def _monitor_cbb_impl() -> dict:
    # 10800s = 3 hours, matching CBE. Mode 2c walks the whole rulebook sidebar and
    # mode 1 fetches Thomson Reuters resolution pages one at a time; neither is
    # quick, and a killed run reads downstream as a source that returned nothing.
    # The revision feed decides WHETHER the crawl runs (dynamic_crawler/
    # cbb_feed_signal.py): revisions since the last full crawl, or a full crawl
    # older than 30 days -> crawl. A feed that cannot be read is reported as
    # 'unavailable' and nothing is crawled. Otherwise skip.
    from dynamic_crawler import cbb_feed_signal as feed
    state = feed.load_state()
    if not state.get("last_full_crawl"):
        state = _seed_cbb_feed_state(feed) or state
    verdict = feed.decide(state)
    logger.info("Central Bank of Bahrain feed: %s", verdict)
    if not verdict["crawl"]:
        # The feed only speaks for sources already in the database. One that has never
        # been crawled (a newly enabled source) is crawled on its own, whatever the
        # feed says; a full crawl is not repeated for it.
        try:
            _, declared, latest = _cbb_db_state()
            fresh = [name for name, ss in declared if not latest.get(ss)]
        except Exception as e:
            logger.warning("CBB: could not check for sources with no rows: %s", e)
            fresh = []
        if fresh:
            logger.info("Central Bank of Bahrain: crawling only sources with no rows: %s", fresh)
            res = _crawl_into_db("cbb", False, timeout=10800, only_sources=fresh)
            res["feed"] = verdict
            res["crawled_only"] = fresh
            return res
        return {"crawled": False, "feed": verdict}
    res = _crawl_into_db("cbb", False, timeout=10800)
    # Recorded only for a run the gate trusted; otherwise the next run crawls again.
    if res.get("run_trustworthy"):
        feed.record_full_crawl()
    res["feed"] = verdict
    logger.info("Central Bank of Bahrain: %s", res)
    return res


def monitor_rera() -> dict:
    """WEEKLY. Eight small section crawls of rera.gov.bh.

    THE CRAWL IS THE SIGNAL BECAUSE DISCOVERY IS, not because a probe fails. RERA
    answers a probe better than almost anything we hold: 117 of 121 stored urls
    return both an ETag and a Last-Modified, and they are stable (8/8 identical
    when fetched twice 0.4s apart). But circulars are partitioned by year, one
    page per year, and a new year is a NEW PAGE — Circulars-issued-in-2026 is a
    404 today. A probe re-reads what we already store, so it can never see that.

    WHY IT IS CHEAP ANYWAY. RERA is small: 15 pages and 123 documents in the
    measured crawl, all server-rendered, no pager, no JS data source, no WAF. This
    is nothing like the CMA walk that takes 2h49m.

    THE 2026 PAGE IS THE THING TO WATCH. `config/sources/rera.yml` seeds the
    circulars source at the PARENT so prefix scope picks up a new year page the
    first time it exists, with no config change. If you ever hand-check it, try
    BOTH spellings: RERA writes `circulars-issued-in-2020` lower case and
    `Circulars-issued-in-2024` capitalised.

    EXPECT A FEW `unknown` AND DO NOT CHASE THEM. Four stored CloudFront urls are
    dead (403 in a browser too — a library problem, not a sweep one), and the two
    documents hosted on rera.gov.bh itself cannot be fetched by a plain HTTP
    client at all: the host omits its intermediate CA, so requests raises
    CERTIFICATE_VERIFY_FAILED where a browser is fine. The crawl is unaffected —
    Playwright runs with ignore_https_errors.
    """
    return _run_exclusive("monitor_rera", _monitor_rera_impl)


def _monitor_rera_impl() -> dict:
    res = _crawl_into_db("rera", False, timeout=5400)
    logger.info("Real Estate Regulatory Authority: %s", res)
    return res


def monitor_sio() -> dict:
    """WEEKLY. Bahrain's Social Insurance Organisation, both sectors.

    THE CRAWL IS THE SIGNAL BECAUSE NOTHING ELSE ANSWERS. Measured 2026-08-25:
    no ETag, no Last-Modified, not even a Content-Length on any sio.gov.bh page,
    so `stored-inventory` has nothing to read; and /sitemap.xml carries a
    <lastmod> on all 106 urls with ONE distinct value — its own build time — so
    the sitemap adapter refuses it by its own gate.

    WHY IT IS CHEAP ANYWAY. Every law is a Bootstrap modal already in the DOM, so
    a section's ~48 laws come from ONE page load: ten page loads and roughly five
    minutes for all 214 documents. That is cheaper than the probe loop it
    replaces would have been.

    ALL TEN SOURCES MUST RUN TOGETHER. `disappeared` is scoped by
    (regulator, source_system) and sio.yml stores just two — "Private Sectors"
    and "Public Sectors" — so the five sources of a sector share one bucket. A
    run that covered only some of them would have the others' documents absent
    from a run that still claims the sector, and only the completeness gate
    between that and a withdrawal proposal. Hence no `only_sources` here.
    """
    return _run_exclusive("monitor_sio", _monitor_sio_impl)


def _monitor_sio_impl() -> dict:
    rep = _crawl_into_db("sio", False)
    logger.info("Social Insurance Organisation (SIO): %s", rep)
    return {"Social Insurance Organisation (SIO)": rep}


def monitor_lloc() -> dict:
    """DAILY. Bahrain's LLOC, the `Latest Legislation` window ONLY.

    WHY NARROWED. config/sources/lloc.yml holds four sources and they are not the
    same kind of thing. Latest is 144 records in 15 requests (~40s) and is where
    new Bahraini legislation appears first, with its Official Gazette number.
    `Legislation By Classification` is 1,583 documents over 2,838 SECONDS
    measured — coverage, not a signal. Dragging it into a nightly job would make
    a 40-second question take 47 minutes.

    WHY `only_sources` AND NOT A SECOND CONFIG. build_crawler is public so the
    workbook path and this path build the same crawler; a `lloc.latest.yml` would
    be the second copy its own docstring warns drifts. One config, one source
    list, narrowed at the call.

    A NAME THAT MATCHES NOTHING RAISES rather than monitoring zero sources — so
    renaming the source in the yml breaks this loudly instead of silently.

    THE CLASSIFICATIONS STILL NEED RUNNING, by hand or on a slow cadence:
        python -m tools.workbook export lloc
    They are not watched by anything today, and that is a deliberate gap, not an
    oversight.

    THE HOST THROTTLES WITH 404. lloc.gov.bh answers a burst with a 1,245-byte
    IIS 404 that parses as an empty page; crawler/lloc_crawler.py holds the retry
    budget for it. Do not schedule this alongside another lloc job.
    """
    return _run_exclusive("monitor_lloc", _monitor_lloc_impl)


def _monitor_lloc_impl() -> dict:
    rep = _crawl_into_db("lloc", False, only_sources=["Latest Legislation"])
    logger.info("LLOC (Latest Legislation): %s", rep)
    return {"Legislation and Legal Opinion Commission (LLOC)": rep}


def monitor_pdpa() -> dict:
    """WEEKLY. Bahrain's PDPA, both sources — TWO page loads for the whole thing.

    THE CRAWL IS THE SIGNAL, and unusually for this list it is also the cheapest
    question available rather than the only one left. Both sources are
    `max_pages: 1`: 60 articles are one page's accordion panels and 20 executive
    decisions are one page's links, so a full re-crawl costs two GETs. Nothing a
    probe loop could ask is cheaper than that, and the crawl already returns 82
    rows with 82 distinct content_hash values.

    WHAT WAS RULED OUT, measured 2026-08-31:

      sitemap           does not exist. /sitemap.xml, /sitemap_index.xml and
                        /en/sitemap.xml all 403 in 111 bytes from AmazonS3, and so
                        does a control path that cannot exist — S3's answer for a
                        missing key. Not a block: the page itself answers 200 in
                        163,302 bytes to a plain request.
      stored-inventory  available but wrong twice over. On "The Law", 60 of 62
                        rows are anchors into ONE page and share one ETag, so it
                        would report all 60 articles modified on any edit to that
                        page. On "Executive Decisions/Orders" the 20 pdfs each
                        have their own honest ETag, but InventorySweep is
                        covers_inventory = False — it re-reads only urls we
                        already store and can never see a NEW decision, which is
                        the main event on that source.
      snapshot-articles right shape, wrong plumbing. The page does parse into 60
                        labelled articles with 60 distinct hashes — but only with
                        Bootstrap 4 class names, which snapshot_sweep() does not
                        thread through, and it reads a snapshot from formfill's
                        store because it exists for SIMAH, a host we cannot crawl
                        at all. We can crawl this one, in one request.

    BOTH SOURCES RUN TOGETHER, and here that is free rather than a constraint:
    pdpa.yml stores one source_system per source, so each has its own
    `disappeared` bucket and neither can strand the other.

    KNOWN GAP: a pdf silently replaced at the same url with the same link text is
    invisible. A discovered document's content_hash is hash("<url>|<title>")
    (generic_crawler/crawler.py:3476); the ETag-reading stamp_declared() path runs
    only for --documents entries. See config/change_signals.yml.
    """
    return _run_exclusive("monitor_pdpa", _monitor_pdpa_impl)


def _monitor_pdpa_impl() -> dict:
    rep = _crawl_into_db("pdpa", False)
    logger.info("Personal Data Protection Authority (PDPA): %s", rep)
    return {"Personal Data Protection Authority (PDPA)": rep}


def monitor_moic() -> dict:
    """WEEKLY. Bahrain's Ministry of Industry and Commerce, all three sources.

    THE CRAWL IS THE SIGNAL, and here it is also the cheap one. Eleven page loads
    for 95 documents: Commerce and Industry are one filtered listing each
    (`?about[0]=19` / `=20`, a clean 74 + 4 partition of the unfiltered 78), and
    Forms is the index plus the eight sidebar categories it discovers by walking.

    WHY NOT stored-inventory, WHICH GENUINELY WORKS HERE. MOIC's tokens are
    honest, unlike PDPA's: every sampled pdf returns a stable Apache size-mtime
    ETag and 90 of 95 rows are distinct pdfs. It loses twice over — a probe is one
    request per document, so 90 against 11; and InventorySweep is
    covers_inventory = False, so it re-reads only what we already hold and cannot
    see a new regulation, a new form, or a new form CATEGORY.

    RULED OUT, measured 2026-09-01: no sitemap (all three paths 404 with the
    site's 44 KB catch-all, as does a control, and robots.txt names none); no
    revision feed (/en/news is press releases — one document link on the page and
    no mention of a decree, resolution or order); snapshot-articles parses 0 items
    because these rows are files, not article text.

    ALL THREE SOURCES RUN TOGETHER. `disappeared` is scoped by
    (regulator, source_system) and moic.yml stores three, so each has its own
    bucket and none can strand another. No `only_sources` here.

    KNOWN GAP: a pdf silently replaced at the same url with the same link text is
    invisible — a discovered document's content_hash is hash("<url>|<title>").
    A deliberate `--signal stored-inventory` run is the thing that catches it, and
    it is worth doing occasionally. Expect 5 false `modified` on the Forms
    placeholders if you do: they point at tag pages whose gzip ETag moves.
    """
    return _run_exclusive("monitor_moic", _monitor_moic_impl)


def _monitor_moic_impl() -> dict:
    rep = _crawl_into_db("moic", False)
    logger.info("Ministry of Industry and Commerce (MOIC): %s", rep)
    return {"Ministry of Industry and Commerce (MOIC)": rep}


def monitor_cbj() -> dict:
    """WEEKLY. The Central Bank of Jordan, all ten Legislation sources.

    THE CRAWL IS THE SIGNAL, and like PDPA and MOIC it is also the cheapest
    question available rather than the only one left. Every source in
    config/sources/cbj.yml is `max_pages: 1`, so the whole regulator is TEN page
    loads for 402 rows: CBJ's pagers and its `ddlCategory1` dropdowns are
    DISPLAY ONLY -- the unfiltered markup already carries every document link,
    measured on the 140-document Payment Systems listing across its six pages.

    WHY NOT stored-inventory, WHICH GENUINELY WORKS HERE. CBJ's tokens are
    honest: every sampled pdf returns a real IIS ETag and a distinct, plausible
    Last-Modified (2025-03-25, 2025-12-17, 2026-03-01), not CMA's current-time
    lie. It loses twice over -- a probe is one request per document, so 376
    against ten; and InventorySweep is covers_inventory = False, so it re-reads
    only urls we already hold and can never see a NEW circular. 376 rather than
    402 because 23 multi-attachment rows carry no document_url by design and 3
    are placeholders, so 26 rows cannot be probed by anything.

    RULED OUT, measured 2026-09-16: no sitemap (/sitemap.xml and
    /sitemap_index.xml 404; /EN/sitemap.xml answers 200 at the same 385,447
    bytes as a control path that cannot exist, so it is the catch-all page;
    robots.txt is 404); no revision feed anywhere in the Legislation menu;
    snapshot-articles parses 0 items because these rows are files, not article
    text.

    ALL TEN SOURCES RUN TOGETHER, and here that is a CONSTRAINT rather than a
    convenience. `disappeared` is scoped by (regulator, source_system) and
    cbj.yml gives all ten `source_system: "Legislation"` so the library nests
    them under one parent folder -- so they share ONE bucket and cannot be gated
    apart. cbj.yml states that trade where it is made.

    KNOWN GAP: a pdf silently replaced at the same url with the same link text is
    invisible -- a discovered document's content_hash is hash("<url>|<title>").
    The honest ETags above are what catches that, so a deliberate
    `--signal stored-inventory` run against a slice is worth doing occasionally.
    Expect 3 rows it cannot answer for: the Instructions, Jordanian Constitution
    and AML/CFT placeholders point at pages that publish no file at all.
    """
    return _run_exclusive("monitor_cbj", _monitor_cbj_impl)


def _monitor_cbj_impl() -> dict:
    rep = _crawl_into_db("cbj", False)
    logger.info("Central Bank of Jordan (CBJ): %s", rep)
    return {"Central Bank of Jordan (CBJ)": rep}


def monitor_cbi() -> dict:
    """WEEKLY, AND OFF. The Central Bank of Iran, both sections.

    THE CRAWL IS THE SIGNAL, and unusually it is not merely the cheapest
    question -- it is the only one that can be asked at all. Four page loads for
    26 rows, ~85 seconds measured 2026-09-23.

    WHY NOTHING CHEAPER EXISTS, measured rather than assumed:

      * stored-inventory CANNOT RUN. `inventory_sweep` probes with
        `requests.get(stream=True)`, and this host refuses `requests` with an
        HTTP 200 carrying an F5 challenge. On the 2026-09-23 export with the
        crawler's own equivalent probe enabled, 26 of 26 rows came back
        `hash_basis: url|title|size` -- every stamp correctly refused because the
        response was the WAF, not the PDF. A probe that always answers `unknown`
        reads as a site that never changes, which is the failure ONBOARDING
        names. It also loses on arithmetic: 26 probes against 4 page loads, and
        InventorySweep is covers_inventory = False so it could never see a new
        instrument anyway.
      * no sitemap: /robots.txt and /sitemap.xml both return the WAF's rejection
        page (the Persian one), 0 <loc>, 0 <lastmod>.
      * no revision feed of SAMA's kind; CBI's News Archive is news about the
        bank, and neither listing carries a date column.
      * snapshot-articles parses 0 items -- these rows are links to PDFs.

    THIS JOB NEEDS A REAL BROWSER, AND THAT IS THE OPERATIONAL CATCH. Every
    other entry on CRAWL_AS_SIGNAL runs headless. CBI does not: `channel:
    chrome` plus a persistent profile plus `headless: false` is what gets past
    the bot wall, and headless was refused even with the real Chrome channel
    (config/sources/cbi.yml section 4). So this cannot be scheduled on a
    headless server as-is. Either give the box a desktop session, or re-measure
    headless before enabling -- do not simply flip `enabled: true` and assume.

    AND IT HOLDS A BROWSER PROFILE. output/.browser/cbi carries the TSPD cookie
    between the first request and the second; Chrome takes an exclusive lock on
    it, so this job must never run concurrently with a manual `export cbi`.
    `_run_exclusive` already prevents two monitor jobs overlapping; it does not
    know about a person at a terminal.

    BOTH SOURCES RUN TOGETHER and cannot be gated apart in a useful way -- one
    crawl covers all four listings, and `disappeared` is scoped per
    (regulator, source_system), so the two sections keep separate buckets while
    sharing one run.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook: this
    path writes straight to MSSQL and CBI has never been promoted. Same rule the
    EDB slot runs under.

    KNOWN GAP: a PDF replaced at the same url with the same title and the same
    rounded size is invisible, because the size is the only field on the listing
    row that moves. The fix is a real ETag, which needs the stamp request to
    carry the browser's cookies -- see `fetch_stamps` in config/sources/cbi.yml.
    """
    return _run_exclusive("monitor_cbi", _monitor_cbi_impl)


def _monitor_cbi_impl() -> dict:
    # No `only_sources`: both sections share one browser profile and one crawl,
    # and narrowing would leave the other section's stored rows absent from a run
    # that still claims its bucket.
    rep = _crawl_into_db("cbi", False)
    logger.info("Central Bank of Iran (CBI): %s", rep)
    return {"Central Bank of Iran (CBI)": rep}


def monitor_cbk_ke() -> dict:
    """WEEKLY, AND OFF. Central Bank of Kenya, Legislation and Guidelines and
    Circulars; the crawl is the signal. Leave the slot disabled until
    output/workbooks/cbk_ke.xlsx is promoted."""
    return _run_exclusive("monitor_cbk_ke", _monitor_cbk_ke_impl)


def _monitor_cbk_ke_impl() -> dict:
    rep = _crawl_into_db("cbk_ke", False)
    logger.info("Central Bank of Kenya (CBK): %s", rep)
    return {"Central Bank of Kenya (CBK)": rep}


def monitor_kda() -> dict:
    """WEEKLY, AND OFF. Karachi Development Authority: Notifications (KDA),
    Orders and Circulars; the crawl is the signal. Leave the slot disabled
    until output/workbooks/kda.xlsx is promoted."""
    return _run_exclusive("monitor_kda", _monitor_kda_impl)


def _monitor_kda_impl() -> dict:
    rep = _crawl_into_db("kda", False)
    logger.info("Karachi Development Authority (KDA): %s", rep)
    return {"Karachi Development Authority (KDA)": rep}


def monitor_cda() -> dict:
    """WEEKLY, AND OFF. Capital Development Authority Islamabad: By-Laws &
    Regulations, CDA Ordinance 1960 and Public Notices; the crawl is the
    signal. Leave the slot disabled until output/workbooks/cda.xlsx is promoted."""
    return _run_exclusive("monitor_cda", _monitor_cda_impl)


def _monitor_cda_impl() -> dict:
    rep = _crawl_into_db("cda", False)
    logger.info("Capital Development Authority Islamabad (CDA): %s", rep)
    return {"Capital Development Authority Islamabad (CDA)": rep}


def monitor_lda() -> dict:
    """WEEKLY, AND OFF. Lahore Development Authority: the Downloads "Documents"
    table, six document types; the crawl is the signal. Leave the slot disabled
    until output/workbooks/lda.xlsx is promoted."""
    return _run_exclusive("monitor_lda", _monitor_lda_impl)


def _monitor_lda_impl() -> dict:
    rep = _crawl_into_db("lda", False)
    logger.info("Lahore Development Authority (LDA): %s", rep)
    return {"Lahore Development Authority (LDA)": rep}


def monitor_kmc() -> dict:
    """WEEKLY, AND OFF. Karachi Metropolitan Corporation: Laws, Acts & Ordinance
    and Office Orders / Circulars; the crawl is the signal. Leave the slot
    disabled until output/workbooks/kmc.xlsx is promoted."""
    return _run_exclusive("monitor_kmc", _monitor_kmc_impl)


def _monitor_kmc_impl() -> dict:
    rep = _crawl_into_db("kmc", False)
    logger.info("Karachi Metropolitan Corporation (KMC): %s", rep)
    return {"Karachi Metropolitan Corporation (KMC)": rep}


def monitor_fop() -> dict:
    """WEEKLY, AND OFF. Federal Ombudsman of Pakistan: the Legal Framework page
    and its two sub-pages; the crawl is the signal. Leave the slot disabled
    until output/workbooks/fop.xlsx is promoted."""
    return _run_exclusive("monitor_fop", _monitor_fop_impl)


def _monitor_fop_impl() -> dict:
    rep = _crawl_into_db("fop", False)
    logger.info("Federal Ombudsman of Pakistan (FOP): %s", rep)
    return {"Federal Ombudsman of Pakistan (FOP)": rep}


def monitor_molj() -> dict:
    """WEEKLY, AND OFF. Ministry of Law and Justice: FIRO, the Stamp Act and the
    Labour Laws category from Pakistan Code; the crawl is the signal. Leave the
    slot disabled until output/workbooks/molj.xlsx is promoted."""
    return _run_exclusive("monitor_molj", _monitor_molj_impl)


def _monitor_molj_impl() -> dict:
    rep = _crawl_into_db("molj", False)
    logger.info("Ministry of Law and Justice (MOLJ): %s", rep)
    return {"Ministry of Law and Justice (MOLJ)": rep}


def monitor_bmp() -> dict:
    """WEEKLY, AND OFF. Banking Mohtasib of Pakistan: the "BMP Rules &
    Regulations" list; the crawl is the signal. Leave the slot disabled until
    output/workbooks/bmp.xlsx is promoted."""
    return _run_exclusive("monitor_bmp", _monitor_bmp_impl)


def _monitor_bmp_impl() -> dict:
    rep = _crawl_into_db("bmp", False)
    logger.info("Banking Mohtasib of Pakistan (BMP): %s", rep)
    return {"Banking Mohtasib of Pakistan (BMP)": rep}


def monitor_plat() -> dict:
    """WEEKLY, AND OFF. Provincial Labour Appellate Tribunals: each province's
    governing labour law; the crawl is the signal. Leave the slot disabled
    until output/workbooks/plat.xlsx is promoted."""
    return _run_exclusive("monitor_plat", _monitor_plat_impl)


def _monitor_plat_impl() -> dict:
    rep = _crawl_into_db("plat", False)
    logger.info("Provincial Labour Appellate Tribunals (PLAT): %s", rep)
    return {"Provincial Labour Appellate Tribunals (PLAT)": rep}


def monitor_peca() -> dict:
    """WEEKLY, AND OFF. Prevention of Electronic Crime: the PECA Acts on the
    National Assembly site; the crawl is the signal. Leave the slot disabled
    until output/workbooks/peca.xlsx is promoted."""
    return _run_exclusive("monitor_peca", _monitor_peca_impl)


def _monitor_peca_impl() -> dict:
    rep = _crawl_into_db("peca", False)
    logger.info("Prevention of Electronic Crime (PECA): %s", rep)
    return {"Prevention of Electronic Crime (PECA)": rep}


def monitor_nacta() -> dict:
    """WEEKLY, AND OFF. National Counter Terrorism Authority: Laws & Policies,
    Guidelines/SOPs and Publications from the site's menu; the crawl is the
    signal. Leave the slot disabled until output/workbooks/nacta.xlsx is
    promoted."""
    return _run_exclusive("monitor_nacta", _monitor_nacta_impl)


def _monitor_nacta_impl() -> dict:
    rep = _crawl_into_db("nacta", False)
    logger.info("National Counter Terrorism Authority (NACTA): %s", rep)
    return {"National Counter Terrorism Authority (NACTA)": rep}


def monitor_edb() -> dict:
    """WEEKLY, AND OFF. The crawl is the signal — measurements on the
    change_signals.yml entry.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook: this
    path writes straight to MSSQL, and EDB has never been reviewed.
    """
    return _run_exclusive("monitor_edb", _monitor_edb_impl)


def _monitor_edb_impl() -> dict:
    # 8 category pages plus 64 law pages. A confirming probe would cost 64 of
    # those 72 requests and still could not discover a law we do not hold.
    res = _crawl_into_db("edb", False, timeout=5400)

    # One more request, against the site's own index of all 64. The completeness
    # gate compares each category to its own last count and so only catches a
    # LARGE drop; this catches a one-law drop, and also sees a law ADDED, which
    # no probe over stored rows can. Rows are already written by here, but every
    # one arrives with status='' and waits for a person.
    from crawler.edb_crawler import index_slugs, inventory_fingerprint
    try:
        index = index_slugs()
        res["inventory_index"] = len(index)
        res["inventory_fingerprint"] = inventory_fingerprint(index)
        res["inventory_verdict"] = "OK" if len(index) == res.get("crawled") else "MISMATCH"
        if res["inventory_verdict"] == "MISMATCH":
            logger.error("EDB inventory mismatch: index lists %d law(s), crawl "
                         "produced %s — review before approving any row",
                         len(index), res.get("crawled"))
    except Exception as e:
        # A failed cross-check must not be reported as a passed one.
        res["inventory_verdict"] = f"UNCHECKED: {e}"
        logger.warning("EDB inventory check did not run: %s", e)

    logger.info("EDB: %s", res)
    return res


def monitor_mlsd() -> dict:
    """WEEKLY, AND OFF. The crawl is the signal — measurements on the
    change_signals.yml entry.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook: this
    path writes straight to MSSQL, and MLSD has never been reviewed.
    """
    return _run_exclusive("monitor_mlsd", _monitor_mlsd_impl)


def _monitor_mlsd_impl() -> dict:
    # 31 requests: the listing read twice (Arabic, then English — the order is
    # load-bearing) plus 29 document fetches. Most of the wall time is OCR, not
    # network — 28 Arabic PDFs, seventeen of which need it on some or all pages.
    res = _crawl_into_db("mlsd", False, timeout=5400)

    # WHETHER ARABIC OCR WAS ACTUALLY AVAILABLE, recorded on the run rather than
    # assumed. Without `ara`, nine of these PDFs return Latin transliteration
    # noise at zero Arabic characters, which the crawler discards — so the run
    # would write nine documents with no text and look otherwise normal. This job
    # reaches OCR through `_repo()`, which loads `.env`, so the languages ARE
    # configured here; the check is what proves it on the day that changes.
    try:
        from processor.Text_Extractor import OCRProcessor
        langs = OCRProcessor.ocr_langs()
        res["ocr_langs"] = langs
        if "ara" not in langs.split("+"):
            logger.error("MLSD crawled with ocr_langs=%r — 'ara' is missing, so "
                         "scanned Arabic PDFs stored NO text. Fix the tesseract "
                         "language setup in .env and re-run before approving any "
                         "row.", langs)
    except Exception as e:
        res["ocr_langs"] = f"UNCHECKED: {e}"
        logger.warning("MLSD OCR language check did not run: %s", e)

    logger.info("MLSD: %s", res)
    return res


def monitor_lmra() -> dict:
    """WEEKLY, AND OFF. The crawl is the signal — measurements on the
    change_signals.yml entry.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook: this
    path writes straight to MSSQL, and LMRA has never been reviewed.
    """
    return _run_exclusive("monitor_lmra", _monitor_lmra_impl)


def _monitor_lmra_impl() -> dict:
    # 97 requests: 6 landing/listing pages, 44 instrument pages and the 47
    # article sub-pages that make up LMRA Law, plus 2 PDF downloads. The article
    # walk is what lets an article amended IN PLACE move the law's fingerprint.
    res = _crawl_into_db("lmra", False, timeout=5400)
    logger.info("LMRA: %s", res)
    return res


def monitor_justice_canada() -> dict:
    """WEEKLY, AND OFF. A cheap probe, not a crawl — measurements on the
    change_signals.yml entry.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook: a
    detected change crawls straight into MSSQL, and this source has never been
    reviewed. Once it is, this job's job is done — see CHEAP_PROBE_SOURCES.
    """
    return _run_exclusive("monitor_justice_canada", _monitor_justice_canada_impl)


def _monitor_justice_canada_impl() -> dict:
    # FOUR requests to detect, because there are four documents and the probe is
    # one HEAD per stored url against `/eng/XML/<CODE>.xml`. A crawl follows only
    # for the Acts whose file actually moved, and costs 2 requests per Act (the
    # landing page, then the XML) — ~1.3 MB for B-3, under 100 KB for A-17 and
    # F-3.3.
    state = REPO_ROOT / "output" / "monitor_targets"
    state.mkdir(parents=True, exist_ok=True)
    regulator = "Department of Justice Canada (JUS)"
    source = "Consolidated Acts"
    tf = state / ("".join(c if c.isalnum() else "_" for c in regulator)[:60] + ".txt")
    rep = _sweep(regulator, source, tf)
    targets = [l.strip() for l in
               (tf.read_text(encoding="utf-8").splitlines()
                if tf.exists() else []) if l.strip()]
    out = {"counts": rep.get("counts", {}), "targets": len(targets),
           "seconds": rep.get("_seconds")}
    # `new` on a detect-only sweep means "first time swept", not a new document,
    # so it must not pull a crawl — same rule as monitor_cheap_probes.
    if targets:
        out["crawl"] = _crawl_into_db("justice_canada", False)
    logger.info("Justice Canada: %s", out)
    return out


def monitor_nbr() -> dict:
    """WEEKLY, AND OFF. The crawl is the signal — measurements on the
    change_signals.yml entry.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook: this
    path writes straight to MSSQL, and NBR has never been reviewed.
    """
    return _run_exclusive("monitor_nbr", _monitor_nbr_impl)


def _monitor_nbr_impl() -> dict:
    # 18 requests: two language switches, the listing read twice (Arabic then
    # English — the order is load-bearing, the language is in the session), seven
    # `/media/` permalink pages and seven PDF downloads, about 3.9 MB. Paced at
    # 3s because this host throttles bursts with 403.
    #
    # THREE rows, not seven: one per `<h2>` section of the page, each carrying
    # its own HTML and its attached PDFs. Reshaped on review 2026-09-01.
    res = _crawl_into_db("nbr", False, timeout=3600)

    # WHETHER ARABIC OCR WAS ACTUALLY AVAILABLE, recorded on the run rather than
    # assumed. Five pages across two of NBR's PDFs carry a text layer that
    # decodes to Latin mojibake; the crawler re-reads them by OCR, and without
    # `ara` it DROPS them instead — so those two instruments would arrive with
    # most of their text missing and the run would otherwise look normal.
    try:
        from processor.Text_Extractor import OCRProcessor
        langs = OCRProcessor.ocr_langs()
        res["ocr_langs"] = langs
        if "ara" not in (langs or "").split("+"):
            logger.error("NBR: tesseract has no 'ara' model (langs=%r). The two "
                         "Arabic-only instruments will be stored with their "
                         "undecodable pages dropped.", langs)
    except Exception as e:                       # pragma: no cover
        logger.warning("NBR: could not read OCR languages: %s", e)

    logger.info("NBR: %s", res)
    return res


def snapshot_report(name: str, source: str = None) -> dict:
    """The state of one saved page, for a run's result and for the API.

    Makes no request: it reads output/snapshots/<name>.manifest.json and asks the
    store whether a live visit would be allowed right now. `state` is what a
    caller acts on -- fresh | aging | stale | missing.
    """
    from dynamic_crawler.formfill.snapshot import SnapshotStore
    store = SnapshotStore(name, REPO_ROOT / "output" / "snapshots")
    m = store.manifest()
    allowed, why = store.may_attempt()
    age = store.age_days()

    # `allowed` above is only the saved page's BACKOFF CLOCK. Whether the job may
    # visit at all is decided by `allow_live` in the source's config, which ships
    # false -- so on its own `allowed: true` reads as "the site can be visited"
    # when the job is in fact incapable of it. `next_run_will_visit` is the answer
    # a person actually wants: would the next scheduled run touch the site?
    allow_live = False
    if source:
        try:
            import yaml
            cfg = yaml.safe_load((REPO_ROOT / "config" / "sources" / f"{source}.yml")
                                 .read_text(encoding="utf-8")) or {}
            kw = ((cfg.get("sources") or [{}])[0].get("init_kwargs") or {})
            allow_live = bool(kw.get("allow_live", True))
        except Exception:
            allow_live = False               # unreadable config: assume the safe answer
    state = store.state()
    return {
        "snapshot": name,
        "state": state,
        "age_days": None if age is None else round(age, 1),
        "captured_at": m.get("captured_at"),
        "last_attempt_result": m.get("last_attempt_result"),
        "consecutive_blocks": m.get("consecutive_blocks", 0),
        "next_attempt_after": m.get("next_attempt_after"),
        "allow_live": allow_live,
        "backoff_allows_visit": allowed,
        "next_run_will_visit": bool(allow_live and allowed and state != "fresh"),
        "why": why,
    }


def monitor_simah() -> dict:
    """WEEKLY. SIMAH under the snapshot-first policy: it reads a SAVED page.

    THE SCHEDULE DOES NOT DECIDE WHEN SIMAH IS VISITED; THE SAVED PAGE'S CLOCK
    DOES. Every run reads output/snapshots/simah.rules.html and touches no
    network. A live visit happens only when config/sources/simah.yml has
    `allow_live: true` AND the saved page is older than max_age_days AND the
    backoff allows it -- one navigation, no retry, 6h/24h/72h/7d/14d after a
    block. So the cron interval can be anything, including too often, and the
    site still sees at most one request per 30 days (or per backoff step).

    `allow_live` SHIPS false. simah.com is Cloudflare-blocked (see
    config/change_signals.yml skip_hosts); flipping it is the decision that the
    block is over, and it follows a deliberate manual visit, not a schedule.
    The order is in config/sources/simah.yml.

    A saved page cannot show a change that happened after it was saved, and past
    grace_days without a successful refresh this RAISES instead of publishing a
    stale page as current -- that failure is the alert.
    """
    return _run_exclusive("monitor_simah", _monitor_simah_impl)


def _monitor_simah_impl() -> dict:
    res = _crawl_into_db("simah", False, timeout=3600)
    res["snapshot"] = snapshot_report("simah.rules", "simah")
    logger.info("SIMAH: %s", res)
    return {"Saudi Credit Bureau (SIMAH)": res}


def monitor_saudi_exchange() -> dict:
    """WEEKLY, AND OFF UNTIL A SNAPSHOT EXISTS. Saudi Exchange, same policy.

    Identical to monitor_simah in what a run may do (see there). The differences:

      * There is no snapshot on a new machine -- output/snapshots/ is not part of
        the code -- so until someone takes the first visit BY HAND every run
        raises "has no snapshot". Loud on purpose, and the reason its slot in
        config/scheduler.yml ships disabled: a job that fails every week teaches
        people to ignore failures.
      * Akamai refuses headless Chromium, so that one manual capture needs a real
        window (Xvfb on a Linux server). A scheduled REPLAY does not: it reads the
        file, and runner.py no longer forces a window for a replay.
      * `allow_live` ships false for the same reason as SIMAH's, plus one more:
        whether THIS machine's address is accepted is unknown until the first
        visit says so.

    The steps, in order, are in config/sources/saudi_exchange.yml.
    """
    return _run_exclusive("monitor_saudi_exchange", _monitor_saudi_exchange_impl)


def _monitor_saudi_exchange_impl() -> dict:
    res = _crawl_into_db("saudi_exchange", False, timeout=3600)
    res["snapshot"] = snapshot_report("tadawul.rules", "saudi_exchange")
    logger.info("Saudi Exchange: %s", res)
    return {"Saudi Exchange": res}

def monitor_qcb() -> dict:
    """WEEKLY. Qatar Central Bank, all six sources.

    THE CRAWL IS THE SIGNAL BECAUSE IT IS CHEAPER THAN THE PROBE. Measured
    2026-09-17: the Legislation half is the site's own SharePoint REST chain —
    6 requests, 1.8 seconds, 85 file rows, every one carrying its own
    `Modified`. A stored-inventory sweep is one request per stored document and
    the library holds 463. That is the same reasoning that moved MOH onto this
    path, against the same shape of API: the probe step would cost more than the
    thing it exists to avoid.

    THE PAGES COULD NOT BE PROBED ANYWAY. The six .aspx pages carry no ETag and
    a Last-Modified equal to the current time — three of three moved between two
    identical calls two seconds apart. config/change_signals.yml holds the full
    measurement, including why the sitemap and a news feed are both dead ends.

    NO `only_sources`, UNLIKE LLOC. Each of the six sources is its own
    source_system, so `disappeared` is scoped per source and a narrowed run
    would be safe — but there is nothing to buy: the whole crawl is roughly
    twenty requests. Narrowing would only create a second way for the monitored
    set and the exported set to drift.

    WHAT IT WILL NOT NOTICE. 350 of the 432 Legislation rows are files harvested
    off a captured page and hashed `url|title`. A file appearing or vanishing
    moves the page row's hash and is caught; a PDF swapped at the same url is
    not. See change_signals.yml for the probe that would catch it and why it is
    not wired.
    """
    return _run_exclusive("monitor_qcb", _monitor_qcb_impl)


def _monitor_qcb_impl() -> dict:
    rep = _crawl_into_db("qcb", False)
    logger.info("Qatar Central Bank (QCB): %s", rep)
    return {"Qatar Central Bank (QCB)": rep}


def monitor_qfcl() -> dict:
    """DAILY. QFCL's own revision feed: four requests instead of 8,034 probes.

    THE THIRD REGULATOR ON THIS PLATFORM. SAMA and CBB publish the same Thomson
    Reuters view (see monitor_cbb, which still crawls blind); QFCL is wired to it
    through dynamic_crawler/tr_feed_signal.py rather than SAMA's module, because
    QFCRA's entry markup does not match SAMA's regex and its feed already links
    the url form the library stores — so this sweep costs ONE request per
    source_system and no per-document resolution at all.

    FOUR SWEEPS, NOT ONE. The feed is regulator-wide but `disappeared` is scoped
    by (regulator, source_system), so each of the four sections in qfcl.yml is
    swept separately and the feed's `book-trail` routes each entry to exactly one
    of them. MEASURED 2026-09-18 over 875 entries: 806 claimed, ZERO claimed
    twice.

    IT DISCOVERS, AND THAT IS NOT WIRED TO INGEST. An entry matching nothing we
    hold is reported in `feed.not_in_library` and left there. SAMA answers its
    own discoveries by running benchmarks/sama_feed_ingest.py; there is no QFCL
    equivalent and one should not be improvised, because ingesting on a signal's
    say-so writes rows nobody has read. The number is the alert; a person runs
    the export.

    IT CANNOT SEE DELETIONS, so `disappeared` still comes from the crawl. Run
    `tools.workbook export qfcl` occasionally for that — the feed makes the crawl
    rare, not unnecessary.
    """
    return _run_exclusive("monitor_qfcl", _monitor_qfcl_impl)


#: The four source_systems in config/sources/qfcl.yml, in the order they are
#: crawled. Kept beside the job rather than imported so a change to the source
#: config cannot silently drop a section from monitoring — if these stop
#: matching, the sweep reports a source with no stored rows, which is visible.
_QFCL_SOURCES = ("QFC Law", "QFC Regulation", "QFCA Rules", "QFCRA Rules")


def _monitor_qfcl_impl() -> dict:
    regulator = "Qatar Financial Centre Legislation"
    state = REPO_ROOT / "output" / "monitor_targets"
    state.mkdir(parents=True, exist_ok=True)
    out, discoveries = {}, 0
    for source in _QFCL_SOURCES:
        tf = state / f"QFCL_{source.replace(' ', '-')}.txt"
        rep = _sweep(regulator, source, tf)
        feed = rep.get("feed", {})
        out[source] = {"counts": rep.get("counts", {}), "feed": feed,
                       "seconds": rep.get("_seconds")}
        discoveries += int(feed.get("not_in_library") or 0)
    if discoveries:
        # Reported, deliberately not acted on. See the docstring.
        out["discovery"] = {
            "not_in_library": discoveries,
            "action": "none taken -- run `python -m tools.workbook export qfcl` "
                      "and read the workbook before anything is stored"}
    logger.info("Qatar Financial Centre Legislation: %s", out)
    return out

def monitor_nca() -> dict:
    """WEEKLY. National Cybersecurity Authority — all five tabs of "Cyber
    Regulations and Operations". The crawl is the signal.

    ENABLED BEFORE ANY WORKBOOK WAS PROMOTED, by explicit decision 2026-09-25.
    Unlike every other new regulator here, the first scheduled run IS the
    ingest: 28 rows written straight to MSSQL with status='' (so still waiting
    for a person), and each run through the requirement/activity analyzers.
    Do NOT also promote output/workbooks/nca.xlsx afterwards — it was exported
    before the fingerprint gained file sizes, so its hashes no longer match and
    every row would read `modified`.

    WHAT IT CATCHES: a new/removed heading or card, an edited description, a
    file re-uploaded to a new url, AND a file replaced at the same url — the
    NCA crawler folds each stored file's size into content_hash
    (crawler/nca_crawler.py::_stamp). The two generic tabs carry no stored
    files. Not caught: a template swapped inside the Cybersecurity Toolkits
    table at the same url and size — its 161 links are HTML, not stored files.

    GO GENTLY. nca.gov.sa dropped every connection from this machine for some
    hours on 2026-09-24 after a day of repeated exports. One weekly run is ~41
    requests; do not add retries or a second slot.
    """
    return _run_exclusive("monitor_nca", _monitor_nca_impl)


def _monitor_nca_impl() -> dict:
    res = _crawl_into_db("nca", False, timeout=3600)
    logger.info("National Cybersecurity Authority (NCA): %s", res)
    return res


def monitor_fema() -> dict:
    """WEEKLY, AND OFF. FEMA's flood-insurance Laws and Regulations — ONE page.

    THE CRAWL IS THE SIGNAL, and as with PDPA it is also the CHEAPEST question
    available rather than the only one left. The source is a single page:
    `max_pages: 5` in config/sources/fema.yml, but only the seed is in scope
    under `scope: prefix`, and three consecutive runs (2026-09-28 17:09,
    2026-09-29 09:38 and 11:19) each reported `n_pages: 1, blocked_pages: 0,
    errors: 0`. Nothing a probe loop could ask is cheaper than one GET.

    IT IS ALSO THE ONLY SIGNAL THAT SEES ANYTHING. The page row's content_hash is
    taken over its VISIBLE TEXT — ONBOARDING Step 2's first preference — and is
    the only hash in this source that can detect an edit; the eleven crawled file
    rows are `document_url | title`, the third and weakest. Every change the
    library can see moves that one hash: the prose edited, a statute link added,
    removed or re-pointed, or FEMA's own "Last updated" line advancing, which is
    inside the captured content on purpose.

    WHY NOT stored-inventory: it is 13 requests against that one page load, the
    same inversion MOIC and CBJ record above. And the one validator measurement
    we have — `stamp_declared` on the declared 1973 row, 2026-09-29 — stored
    `url|title (WEAK - no server stamp)`, which collapses "the server sent no
    header" and "the request was refused" into one answer on a host that met our
    first plain GET with a 420-byte Akamai 403. `version_token` separates them
    (`probe-failed` vs `url+title`); until someone runs one supervised sweep,
    stored-inventory is ruled out on MISSING EVIDENCE, not on a measurement.

    NOT MEASURED, DELIBERATELY: whether fema.gov publishes a usable sitemap. That
    needs requests to a host under the one-supervised-run rule in fema.yml's
    header. Worth trying in the same session as that sweep — FEMA is Drupal, and
    a real <lastmod> for this url would beat everything here.

    BOTH SOURCES RUN TOGETHER, and they must. fema.yml holds the generic crawl
    and one `mode: declared` entry for the Flood Disaster Protection Act of 1973,
    which the crawl cannot produce — FEMA links it to the 1968 Act's file and the
    crawl keys documents by (url, section_path). They share one source_system, so
    `disappeared` is scoped across both; running them separately would make each
    propose the other's rows as withdrawn.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook. A
    detected change goes through `_crawl_into_db`, which writes STRAIGHT TO
    MSSQL, and nothing here has been promoted — enabling it now would make the
    first scheduled run be the ingest, which is what the workbook step exists to
    prevent. Same rule the CRAWL_AS_SIGNAL header states, and the way MLCU and
    CBE shipped.

    THIS JOB DOES NOT GO AWAY once the workbook is promoted: the crawl IS the
    signal, so there is no CHEAP_PROBE_SOURCES entry for it to graduate into, the
    way a probe-based source would. Enable the slot and leave the function be.

    WHAT IT CANNOT SEE: a new FEMA instrument published anywhere but this page.
    The crawl is one url with `scope: prefix`, so the siblings named in fema.yml
    (.../congressional-reauthorization, .../2006-evaluation) stay invisible until
    each is added as its own source with its own source_system.
    """
    return _run_exclusive("monitor_fema", _monitor_fema_impl)


def monitor_fincen() -> dict:
    """WEEKLY, AND OFF. FINCEN's Statutes and Regulations — ONE page, 3 rows.

    THE CRAWL IS THE SIGNAL, and here the alternative was measured with a real
    expectation that it would win. The declared AML Act fact sheet carries a
    genuine `last-modified` stamp — the first affirmative validator any United
    States source in this library has produced — so `stored-inventory` looked
    justified. It is not, and the reason is which url holds the token.

    MEASURED 2026-09-29 through dynamic_crawler.fingerprint.version_token, three
    passes over every stored url:

        FY2021 NDAA (govinfo.gov)       last-modified+length   stable
        FINCEN Fact Sheet (fincen.gov)  last-modified+length   stable
        FinCEN's Legal Authorities      url+title              NO TOKEN

    The page answers a ranged GET with neither ETag nor Last-Modified. It is also
    the only row whose content_hash is taken over visible TEXT, and therefore the
    only one that can detect an edit at all — the two pdfs are files this pass
    never downloads. So a probe loop would cost 3 requests against the crawl's 1
    page load and would be blind to FINCEN rewriting its own statement of legal
    authority, which is the event worth watching.

    THE CRAWL STILL CATCHES THE REPLACED FILE. The fact sheet is a `mode:
    declared` row and `stamp_declared` re-asks the server on every run, so its
    hash is validator-based and moves when FINCEN swaps the pdf. The probe's one
    advantage is obtained inside the crawl.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook. A
    detected change goes through `_crawl_into_db`, which writes STRAIGHT TO
    MSSQL, and output/workbooks/fincen.xlsx has not been promoted.

    CHEAPEST OF THE FOUR US SOURCES TO RUN: fincen.gov answers a plain GET with
    200 from nginx, no challenge and no JS — unlike ffiec.gov, whose crawl needs
    a real browser, and unlike fema.gov, which sits behind Akamai.

    NOT COVERED: the govinfo NDAA pdf is a crawled row hashed
    `document_url | title`, so GPO replacing that package is invisible here. It
    is an enrolled public law; watching it properly is a govinfo source of its
    own, not a change to this job.
    """
    return _run_exclusive("monitor_fincen", _monitor_fincen_impl)


def _monitor_fincen_impl() -> dict:
    # Both sources, so the declared fact sheet is re-stamped alongside the crawled
    # rows and `disappeared` compares a complete inventory. No `only_sources`.
    rep = _crawl_into_db("fincen", False)
    logger.info("Financial Crimes Enforcement Network (FINCEN): %s", rep)
    return {"Financial Crimes Enforcement Network (FINCEN)": rep}


def monitor_fdic() -> dict:
    """WEEKLY, AND OFF. FDIC's Fair Lending laws — section IV-1 of the Consumer
    Compliance Examination Manual. ONE page, 3 rows.

    THE CRAWL IS THE SIGNAL, AND THE ALTERNATIVE WAS MEASURED TO LIE. This host
    is cooperative — www.fdic.gov answers a plain GET with 200, no challenge and
    no JS — so `stored-inventory` was a real option here in a way it is not on
    ffiec.gov or fema.gov. It was measured through
    dynamic_crawler.fingerprint.version_token, the function the sweep calls:

        FIL-5-2015        fil15005.pdf       last-modified+length   stable
        FDIC Final Rule   ...sum-b-fr.pdf    last-modified+length   stable
        IV-1 Fair Lending the page           etag-opaque            MOVES

    THE PAGE'S ETag IS THE CURRENT TIME — an epoch with "-gzip" on it:

        1790753931-gzip = 2026-09-30 07:38:51 UTC   (the 1st request)
        1790760482-gzip = 2026-09-30 09:28:02 UTC   (the 2nd)

    while the page's own "Last Updated: August 29, 2025" never moved. So a probe
    loop would report this source `modified` on every sweep — the CMA
    false-change pattern (1,134 of them) on a different host, caught before it
    was wired rather than after.

    THAT IS A DIFFERENT FAILURE FROM FINCEN'S, worth keeping straight: FINCEN's
    page returns no token and a sweep there would be SILENT about the only row
    that can detect an edit. FDIC's returns one that always moves, so a sweep
    here would be LOUD about a row that never changed — which costs more, because
    a reviewer who stops opening the diffs misses the real edit when it arrives.

    WHAT THE CRAWL SEES INSTEAD: the page row's content_hash is taken over
    120,579 characters of visible text, the largest stored document in this
    library. An edit to the examination procedures, a statute added, a citation
    re-pointed — each moves that hash, and none of them touches a header.

    THIS JOB WRITES A SIDECAR'S WORTH OF TEXT. `fdic.xlsx` is the first US
    workbook whose cells overflow Excel's 32,767 limit; a change detected here
    goes through `_crawl_into_db` to MSSQL, which has no such limit, so the
    sidecar is an export concern rather than a monitoring one. It is named here
    only so nobody reads a 32k preview out of the workbook and thinks the job
    stored a truncated page.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/fdic.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db`, which writes STRAIGHT TO MSSQL — enabling it first
    would make the first scheduled run the ingest.

    NOT COVERED: the rest of the manual. This source is section IV-1 and `scope:
    prefix` resolves to that page's own path, so the other sections are invisible
    here. Each is its own source with its own source_system when the library
    wants it, and each will need its own line on this dict.
    """
    return _run_exclusive("monitor_fdic", _monitor_fdic_impl)


def _monitor_fdic_impl() -> dict:
    # Both sources, so the declared final rule is re-stamped alongside the
    # crawled rows and `disappeared` compares a complete inventory over the
    # (regulator, source_system) pair it is scoped by. No `only_sources`.
    rep = _crawl_into_db("fdic", False)
    logger.info("Federal Deposit Insurance Corporation (FDIC): %s", rep)
    return {"Federal Deposit Insurance Corporation (FDIC)": rep}


def monitor_dfa() -> dict:
    """WEEKLY, AND OFF. The Dodd-Frank Act — ONE page, 1 row.

    READ THE SOURCE CAVEAT FIRST. The page this job watches is a Heritage
    Foundation "Heritage Explains" article: a policy advocacy organisation's
    commentary ON the Act, not the Act, and not a regulator's publication. The
    statute itself was briefly carried as a declared govinfo row and has been
    removed from config/sources/dfa.yml, so THIS JOB WATCHES A COMMENTARY PAGE
    AND NOTHING WATCHES PUBLIC LAW 111-203. That is a library decision, recorded
    here because the job name reads like it covers the Act.

    THE CRAWL IS THE SIGNAL BECAUSE NO CHEAP QUESTION EXISTS — not because one
    was weighed and found expensive. Measured 2026-10-05 through
    dynamic_crawler.fingerprint.version_token, the function the sweep calls:

        the page     ('', 'probe-failed')  in 0.7s

    and the same request by hand, same User-Agent and same Range header, to learn
    why:

        HTTP 403, Server: cloudflare, CF-Mitigated: challenge
        <title>Just a moment...</title>, no ETag, no Last-Modified

    A CHALLENGE IS NOT A BLOCK. robots.txt answers 200 from this address and none
    of its 34 Disallow rules matches our path, so the host is not refusing us —
    it is refusing a client that cannot run JavaScript. A browser clears it; the
    supervised export did, with status ok, 1 page, 0 blocked, 0 errors, 0
    retries. This is therefore NOT a skip_hosts case, and it must not become one
    by being retried badly: ONBOARDING section 3 — "a scheduled retry is not a way
    out of a block, it is what makes one."

    THIS IS THE THIRD WAY A US HOST HAS DEFEATED A PROBE, and the three are not
    equivalent: FINCEN answers with no token (a sweep would be silent), FDIC
    answers with an ETag that is the request time (a sweep would be loud), and
    this one does not answer a probe at all (a sweep would be blind). The first
    two were judgement calls. This one is not.

    TWO THINGS WERE CHECKED BEFORE PUTTING A CRAWL ON A SCHEDULE AGAINST A
    CHALLENGED HOST, because a refused run can fail in two opposite ways:

      1. IT RETURNS NOTHING. One stored row, zero observed, a 100% drop.
         `withdrawal.count_drop(0, 1)` returns None — max(1, 5% of 1) = 1 and the
         loss is 1 — so THE COUNT GATE IS INERT HERE. `withdrawal.gate` is what
         refuses, on its empty-run rule. Both were called rather than assumed,
         because the count gate is the one a reader expects to be doing the work.
      2. IT STORES THE CHALLENGE AS THE DOCUMENT, which is worse: the row
         survives and its content_hash becomes the hash of an interstitial.
         `blockcheck.text_is_blocked` returns "Just a moment" for this host's 403
         title and "" for the real title "The Dodd-Frank Act", so the run reports
         blocked instead of writing a version row.

    WHAT THE CRAWL DETECTS: the page row's content_hash is taken over 9,518
    characters of visible text. Heritage revising or withdrawing the explainer
    moves it; nothing in a header would.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/dfa.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db`, which writes STRAIGHT TO MSSQL — enabling it first
    would make the first scheduled run the ingest.
    """
    return _run_exclusive("monitor_dfa", _monitor_dfa_impl)


def _monitor_dfa_impl() -> dict:
    # One source, so no `only_sources` — there is nothing to scope away. If the
    # govinfo statute is ever declared again, it belongs in this same run so
    # `disappeared` compares a complete inventory for the pair.
    rep = _crawl_into_db("dfa", False)
    logger.info("Dodd-Frank Wall Street Reform and Consumer Protection Act: %s", rep)
    return {"Dodd-Frank Wall Street Reform and Consumer Protection Act": rep}


def monitor_dfpi() -> dict:
    """WEEKLY, AND OFF. California DFPI's rulemaking — 26 laws, 564 rows.

    THE CRAWL IS THE SIGNAL BECAUSE NO CHEAP QUESTION EXISTS. Not weighed and
    found expensive, as on FDIC and FINCEN — found IMPOSSIBLE, the way Dodd-Frank
    was, and on the same Cloudflare managed challenge.

    MEASURED 2026-10-08 through dynamic_crawler.fingerprint.version_token, the
    function the sweep itself calls, two passes over four urls:

        the index page                ('', 'probe-failed')   both passes
        a law page                    ('', 'probe-failed')   both passes
        a stored pdf (wp-content)     ('', 'probe-failed')   both passes
        another stored pdf            ('', 'probe-failed')   both passes

    and an OFF-HOST url as the control, to prove the probe code is not the thing
    that is broken:

        oal.ca.gov                    'Thu, 08 Oct 2026 08:55:26 GMT|'  stable

    The same requests by hand are HTTP 403, Server: cloudflare, with no ETag, no
    Last-Modified and no Content-Length — on the PDFs as well as the pages, so
    there is no "files are served by the CDN" exception to fall back on. A
    stored-inventory sweep here would be 564 requests that all fail.

    `sama-feed` WAS LOOKED FOR FIRST, as ONBOARDING Step 8 requires. The index's
    "Rulemaking Notices" heading is not a what-changed page: its only link is a
    GovDelivery EMAIL SUBSCRIPTION form. There is no published list of recent
    rulemaking actions to read.

    `sitemap` NOT MEASURED, and it would not help if it existed: the sweep's
    probe is a plain HTTP client and every url on this host refuses one. A
    sitemap would have to be fetched through the same browser the crawl already
    launches, at which point it is not the cheaper question.

    WHAT THE CRAWL SEES, AND WHAT IT STILL CANNOT. Every one of the 565 records
    in the change-state file is `url+title (identity only — cannot detect an
    edit)`, ONBOARDING Step 2's weakest preference. The five stored page rows
    hash visible text and can detect an edit; the other 559 cannot. So this job
    reliably catches a document ADDED, REMOVED or RE-POINTED — which on a
    rulemaking index is the main event, since each PRO proceeding appears as new
    links under a new heading — and does NOT catch DFPI replacing a PDF behind an
    unchanged url. Closing that gap means fetching each document through the
    browser for a content hash, which is a separate decision.

    THIS JOB NEEDS A VISIBLE BROWSER WINDOW, and it is the only job on this list
    that does. Headless is refused by the host even with a profile that has
    already cleared the challenge — tested directly, not assumed. A headless
    scheduler box will report a regulator with no documents, and it will report
    it as `zero` rather than `blocked`, which is the engine gap
    config/sources/dfa.yml documents. DFPISectionCrawler._get answers that by
    warning on an uncleared challenge instead of returning an empty page, so a
    refused run says so rather than looking like an empty regulator.

    DO NOT ADD A RETRY if a run is ever refused. ONBOARDING section 3: a
    scheduled retry is not a way out of a block, it is what makes one.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/dfpi.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db` straight to MSSQL — enabling it first would make the
    first scheduled run the ingest.

    NOT COVERED: everything on dfpi.ca.gov that is not the rulemaking index.
    Opinion letters, legal process information, enforcement actions and the CCFPL
    pages are each their own source with their own source_system when the library
    wants them, and each will need its own line on this dict.
    """
    return _run_exclusive("monitor_dfpi", _monitor_dfpi_impl)


def _monitor_dfpi_impl() -> dict:
    # One source, so no `only_sources`. The whole regulator is the index and the
    # 26 laws it names, in one crawl, so `disappeared` compares a complete
    # inventory for the pair.
    rep = _crawl_into_db("dfpi", False)
    logger.info("Department of Financial Protection and Innovation (DFPI): %s", rep)
    return {"Department of Financial Protection and Innovation (DFPI)": rep}


def monitor_occ() -> dict:
    """WEEKLY, AND OFF. The OCC's three topic areas -- 23 subtopics, 349 rows.

    THE CRAWL IS THE SIGNAL, and unlike DFPI that is a choice rather than the
    only thing left. Two cheaper questions exist here. Both were measured on
    2026-10-12 and both fail -- one of them quietly, which is the dangerous way.

    `stored-inventory` HAS NO TOKEN ON THE PAGES. HEAD against the subtopic
    pages returns 200 with neither ETag nor Last-Modified -- checked on
    /topics/supervision-and-examination/capital/index-capital.html and
    /topics/laws-and-regulations/litigation/index-litigation.html. The static
    PDFs under /news-issuances/ DO answer with both, honestly and stably across
    two passes, so a probe would cover the FILES and be blind to the PAGES that
    list them. On this regulator the page is the thing worth watching: a
    subtopic gaining or losing a link is the whole event.

    `sitemap` IS THE INTERESTING ONE, because it passes every test except the
    one that matters. https://www.occ.gov/sitemap.xml is a flat <urlset> -- not
    a <sitemapindex>, so `parse_sitemap` reads it rather than raising -- holding
    15,283 urls, EVERY one carrying a <lastmod>, dated across 2014-2026 rather
    than all stamped today. It clears `assess`: 319 of our 349 rows are in it,
    91.4%, comfortably over the 80% `min_overlap`, and all 23 subtopic pages are
    present.

    IT IS STALE ANYWAY. The Financial Technology subtopic is listed with lastmod
    2024-04-17. Its static HTML, fetched the same day, links news releases from
    2021, 2022, 2023, 2024, 2025 and 2026 -- including
    /news-issuances/news-releases/2026/nr-occ-2026-78.html and GENIUS Act
    material that did not exist in 2024. The page gained documents and its
    lastmod did not move.

    THAT IS THE FAILURE DIRECTION THAT CANNOT BE PATCHED. CMA's Last-Modified
    lies LOUDLY -- it is the current time, 1,134 false changes -- and
    `confirm: true` answers it by re-hashing the visible text. A token that lies
    QUIETLY reports "unchanged" while the regulator publishes, and no `confirm`
    setting reaches it, because confirm only re-checks rows the signal has
    already flagged. A signal that misses is worse than one that cries wolf.

    `sama-feed` WAS LOOKED FOR FIRST, as ONBOARDING Step 8 requires. OCC does
    publish a newsroom and bulletins-by-year, but that is its press output, not
    a "what changed under Laws & Regulations" page. Pointed at the newsroom it
    would report news, and most of what this regulator stores is not news.

    THE CRAWL IS 26 REQUESTS AND ABOUT 30 SECONDS -- the topics sitemap once
    per source, plus the 23 subtopic pages, one row each. Plain `requests` with
    HTTP 200 on the first try: no browser, no Cloudflare challenge, no
    persistent profile. It is the cheapest job on this list and, unlike
    monitor_dfpi, safe on a headless box.

    THIS DOCSTRING HAS CARRIED TWO OTHER FIGURES. Both were honest when written
    and the history is kept because it explains the SHAPE, not just the cost:

        subtopic as a folder of bare links   26 req   349 rows,  23 with text
        the same, every link fetched        ~262 req  349 rows, 283 with text
        THE SUBTOPIC PAGE IS THE ROW         26 req    23 rows,  23 with text

    The middle line was an attempt to fix the first, where 326 of 349 rows were
    a url and a title with nothing behind them against FDIC's 984 of 991 with
    text. The answer was not to fetch the links but to stop promoting them: the
    subtopic page IS the document, and its links live inside its stored body.

    WHAT IT SEES. All 23 rows hash VISIBLE TEXT, so an EDIT to any subtopic
    page is caught outright rather than only its appearance and disappearance.
    That is ONBOARDING Step 2's FIRST preference.

    IT IS NOT UNUSUAL, AND AN EARLIER VERSION OF THIS DOCSTRING SAID IT WAS.
    Measured across all 36 workbooks in output/workbooks on 2026-10-12, a body
    stored for every row is ordinary here: qfcl 8004/8034, qfcl_qfca_rules
    781/783, mc 51/51, mhrsd.regs 63/63, cbb_reg_res 71/71, with fdic at 99%
    and sama at 98%.

    WHAT IS ACTUALLY DIFFERENT is that OCC has no FILE rows at all. The low
    figures elsewhere -- DFPI 5%, QCB 3%, MOH and CBJ and ZATCA 0% -- are
    regulators whose rows are mostly PDFs, and nothing in this repo fetches a
    file for its text. So the absence of a `url|title` tail here follows from
    the agreed shape, not from a better fingerprint.

    NOR DOES THE `hash_basis` FIELD MEAN WHAT IT LOOKS LIKE. It reads "(none
    declared)" on 961 of fdic's rows and on all 6,107 of sama's, because most
    crawlers never set it; the engine hashes page text regardless. Only fdic,
    dfpi and occ declare a basis string at all.

    WHAT IT CANNOT. A document one of these pages LINKS to -- a PDF replaced
    behind an unchanged url -- is invisible, because those files are not rows.
    That follows from the agreed shape rather than from a weakness in the
    signal: the subtopic page is the last level, and what it links is recorded
    inside its body.

    THE FURNITURE STRIPPING IS THEREFORE PART OF THE SIGNAL, not tidiness.
    "Share This Page" is on effectively every page on the site, "Popular Links"
    on 54 and "Top Tasks" on 49 of the pages measured, and "Related News and
    Issuances" is a rolling three-item feed on 19 of the 23. Left in the stored
    text, OCC reshuffling its own quick links -- or publishing any news at all
    -- would report most of this regulator as modified.

    THREE SOURCES, ONE CRAWL, and no `only_sources`: the three topic areas go
    together so `disappeared` compares a complete inventory for each pair.
    config/change_signals.yml carries THREE entries, one per source_system,
    because `settings_for` keys on the PAIR -- FDIC ran with three of its four
    source systems unlisted, falling back silently to `stored-inventory`, for
    exactly this reason.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/occ.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db` straight to MSSQL -- enabling it first would make
    the first scheduled run the ingest.

    NOT COVERED: the two topic areas occ.gov publishes that the library did not
    take, Economics and Charters & Licensing, and everything outside /topics/.
    Each is its own source with its own source_system when the library wants it,
    and each will need its own line on this dict.
    """
    return _run_exclusive("monitor_occ", _monitor_occ_impl)


def _monitor_occ_impl() -> dict:
    # No `only_sources`: the regulator is its three topic areas, crawled
    # together, so `disappeared` sees a complete inventory for every pair.
    rep = _crawl_into_db("occ", False)
    logger.info("Office of the Comptroller of the Currency (OCC): %s", rep)
    return {"Office of the Comptroller of the Currency (OCC)": rep}


def monitor_hhs() -> dict:
    """WEEKLY (SAT 12:00), AND OFF. HHS's "Explore Laws and Regulations" block:
    ten sections, ~6,040 rows, ~5,840 of them Guidance Portal items.

    THE CRAWL IS THE SIGNAL, because no cheaper question reaches the source:
    www.hhs.gov answers a plain client with Akamai's 403, which rules out a
    probe. Full measurements on the config/change_signals.yml entry.

    THE FULL CRAWL IS TOO LONG FOR A WEEKLY JOB: ~3.5 h in the guidance detail
    pages alone (export of 2026-10-19). So this job sets
    HHS_DETAIL_REFRESH_DAYS (default 28): the whole guidance LISTING is still
    read every run (1,140 pages -- it is what sees an item added, withdrawn, or
    its status / issue date changed), but a detail page is read only for a new
    item, plus the oldest quarter of the kept ones each week. A detail page
    only says which hhs.gov file an item links; see
    `HHSExploreCrawler.detail_refresh_days`. The nine other sections are
    crawled in full. Expect about an hour; the FIRST run on a machine with no
    `~/.cache/hhs_progress/guidance_details.json` reads every detail page
    (~4 h) -- an export on the same machine seeds it.

    HHS DOES WITHDRAW GUIDANCE: between 2026-10-16 and 10-19 it unpublished
    about 221 CMS items and published about 221 others. A run that sees that
    reports them as disappeared and new -- correctly.

    A SHORT RUN SAYS SO. Unread detail pages, Akamai-refused section pages and
    the FR/eCFR block each add a "coverage gap" warning, which makes the run
    untrusted: nothing it missed is proposed for withdrawal.

    Through a HEADED persistent Chrome -- the same requirement as monitor_dfpi,
    so this job cannot run on a headless box, and not while an export holds
    the same profile.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/hhs.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db` straight to MSSQL.

    IF A RUN IS REFUSED it reports and stops. Do not add a scheduled retry --
    that is what makes a block (ONBOARDING section 3). The crawler's own single
    paced retry of refused guidance pages is inside the run.
    """
    return _run_exclusive("monitor_hhs", _monitor_hhs_impl)


def _monitor_hhs_impl() -> dict:
    days = os.getenv("HHS_DETAIL_REFRESH_DAYS", "28")
    os.environ["HHS_DETAIL_REFRESH_DAYS"] = days     # read by HHSExploreCrawler
    rep = _crawl_into_db("hhs", False, timeout=21600)
    rep["detail_refresh_days"] = days
    logger.info("Department of Health and Human Services (HHS): %s", rep)
    return {"Department of Health and Human Services (HHS)": rep}


def monitor_ncua() -> dict:
    """WEEKLY, AND OFF. NCUA's UDAAP chapter -- ONE page, one row.

    THE CRAWL IS THE SIGNAL, and the cheapest question available: the source is
    one page load (`max_pages: 1`, `max_depth: 0`), so nothing a probe loop could
    ask costs less.

    `stored-inventory` WAS MEASURED AND LIES LOUDLY. 2026-10-19 06:26 UTC, two
    plain GETs 9 seconds apart: Last-Modified 06:04:43 GMT that morning and an
    ETag of the same instant, while the page's own line reads "Last modified on
    06/18/26". Those headers are Drupal's page-cache build time (max-age=3600),
    so a sweep would report the page modified nearly every week -- the FDIC
    ETag pattern.

    WHAT IT SEES. The row hashes its VISIBLE TEXT after crawler/ncua_crawler.py
    removes the furniture, and that text keeps the page's "Last modified" line,
    so any edit that advances NCUA's stamp moves the hash. Two exports
    (2026-10-19 11:04 and 11:19) gave the same hash and byte-identical html.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/ncua.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db`, which writes STRAIGHT TO MSSQL.
    """
    return _run_exclusive("monitor_ncua", _monitor_ncua_impl)


def _monitor_ncua_impl() -> dict:
    rep = _crawl_into_db("ncua", False)
    logger.info("National Credit Union Administration (NCUA): %s", rep)
    return {"National Credit Union Administration (NCUA)": rep}


def monitor_cfpb() -> dict:
    """WEEKLY (SAT 18:00), AND OFF. Every source in config/sources/cfpb.yml:
    CFPB's Interactive Bureau Regulations -- one source per regulation (1026,
    1030), one row per page of each regulation's table of contents -- and the
    TRID resource page, its linked pages and PDFs.

    THE CRAWL IS THE SIGNAL: www.consumerfinance.gov answers a plain client with
    Akamai's 403, which rules out a probe. The crawl re-reads each table of
    contents, so pages CFPB adds or drops arrive as new / disappeared rows with
    no config change. Pages refused mid-run are a "coverage gap", so a short run
    proposes nothing for withdrawal. HEADLESS Chrome reads the site (measured
    2026-10-22), so unlike monitor_dfpi and monitor_hhs it needs no desktop.
    Full measurements on the config/change_signals.yml entries.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/cfpb.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db`, which writes STRAIGHT TO MSSQL.
    """
    return _run_exclusive("monitor_cfpb", _monitor_cfpb_impl)


def _monitor_cfpb_impl() -> dict:
    rep = _crawl_into_db("cfpb", False)
    logger.info("Consumer Financial Protection Bureau (CFPB): %s", rep)
    return {"Consumer Financial Protection Bureau (CFPB)": rep}


def monitor_frrs() -> dict:
    """WEEKLY, AND OFF. FRRS Regulations H, BB, X and DD, one page row each; the crawl
    is the signal. Leave the slot disabled until frrs.xlsx is promoted: a
    detected change goes through `_crawl_into_db` STRAIGHT TO MSSQL.
    """
    return _run_exclusive("monitor_frrs", _monitor_frrs_impl)


def _monitor_frrs_impl() -> dict:
    rep = _crawl_into_db("frrs", False)
    logger.info("Federal Reserve Regulatory Services (FRRS): %s", rep)
    return {"Federal Reserve Regulatory Services (FRRS)": rep}


def monitor_ffiec() -> dict:
    """WEEKLY, AND OFF. FFIEC's Cybersecurity Awareness resources — ONE page.

    THE CRAWL IS THE SIGNAL, and it is the cheapest question available. The
    config allows `max_pages: 20` / `max_depth: 2`, but `scope: prefix` on
    /resources/cybersecurity-awareness leaves nothing beneath it to walk: the
    2026-09-28 run reported `n_pages: 1, n_documents: 8, blocked_pages: 0`. A
    stored-inventory sweep would be 9 requests against that one, and it could
    never see a NEW statement appear on the page — which on a resources listing
    is the main event, the same covers_inventory = False argument PDPA and MOIC
    record above.

    THIS ONE IS NOT AS CHEAP AS IT LOOKS, AND THAT MATTERS FOR SCHEDULING. FEMA's
    page answers a plain GET; this host does not. www.ffiec.gov sits behind a
    Cloudflare managed challenge that refuses every JS-less client, so the run
    needs a real browser and `strategy: generic` — see config/sources/ffiec.yml's
    header, which records a plain `requests` GET returning 403 "CAPTCHA Error".

    AND A REFUSED RUN LIES ABOUT WHY. ffiec.yml's last section documents two
    engine gaps that make a WAF wall read as a failed extraction: blockcheck's
    BLOCK_RE misses some wall skins, and crawler.py `continue`s past a short 4xx
    body before the block check runs. So a run reporting `zero` with "check shape
    and scope" may be a challenge page. CHECK THE HTTP STATUS BEFORE BELIEVING A
    ZERO, and do not respond by retrying — ONBOARDING §3 is explicit that a
    scheduled retry is not a way out of a block, it is what makes one.

    LEAVE THE SCHEDULER SLOT DISABLED until a person has read the workbook.
    output/workbooks/ffiec.xlsx has not been promoted, and a detected change goes
    through `_crawl_into_db`, which writes STRAIGHT TO MSSQL.

    KNOWN GAP, NOT FIXABLE FROM CONFIG: the 2014 webinar deck is stored as "View
    Slides", the button's label rather than the document's name, which sits on
    the line above the link. Recorded as finding 2 on config/sources/ffiec.yml —
    the nca.yml case exactly. A reviewer fixes it at `status = ''`.
    """
    return _run_exclusive("monitor_ffiec", _monitor_ffiec_impl)


def _monitor_ffiec_impl() -> dict:
    rep = _crawl_into_db("ffiec", False)
    logger.info("Federal Financial Institutions Examination Council (FFIEC): %s", rep)
    return {"Federal Financial Institutions Examination Council (FFIEC)": rep}


def _monitor_fema_impl() -> dict:
    # Both sources, so the declared 1973 Act is re-read with the crawled twelve
    # and `disappeared` compares a complete inventory. No `only_sources`.
    rep = _crawl_into_db("fema", False)
    logger.info("Federal Emergency Management Agency (FEMA): %s", rep)
    return {"Federal Emergency Management Agency (FEMA)": rep}


def _forms_for(regulator: str) -> list:
    """Every hints form that crawls this regulator, sorted for determinism.

    A regulator is not always one form: MOH is split recent/archived and ZATCA
    is split five ways (taxes, agreements, and three Information Exchange
    Portal sub-forms), all sharing one (regulator, source_system) pair in
    change_signals.yml because that is what the sweep probes as one source.
    Returning only the first match (the old behaviour) meant a probe could
    detect a change and then hand it to the wrong form to re-crawl, which
    finds nothing in its own listing and drops the change silently.
    """
    from dynamic_crawler.formfill.schema import load_hints
    hints = REPO_ROOT / "dynamic_crawler" / "hints"
    forms = []
    for p in sorted(hints.glob("*.yml")):
        try:
            lib = (load_hints(str(p)).get("library") or {})
        except Exception:
            continue
        if lib.get("regulator") == regulator:
            forms.append(p.stem)
    return forms


def _config_source_for(regulator: str):
    """The config/sources/<name>.yml stem whose `regulator:` field matches --
    the equivalent of `_forms_for`, but for a regulator crawled through the
    generic config path (crawler/generic_crawler_wrapper.py) rather than a
    dynamic_crawler/hints form. Needed because `_forms_for` alone cannot see
    KDIPA, which config/sources/kdipa.yml declares directly with no hints
    file at all.
    """
    import yaml
    src_dir = REPO_ROOT / "config" / "sources"
    for p in sorted(src_dir.glob("*.yml")):
        try:
            cfg = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
        except Exception:
            continue
        if cfg.get("regulator") == regulator:
            return p.stem
    return None


__all__ = ["monitor_cheap_probes", "monitor_sama", "monitor_mc", "monitor_cma",
           "monitor_mlcu", "monitor_cbe", "monitor_bahrain_bourse", "monitor_cbb",
           "monitor_rera", "monitor_sio", "monitor_lloc", "monitor_pdpa",
           "monitor_moic", "monitor_cbj", "monitor_edb", "monitor_mlsd",
           "monitor_lmra", "monitor_justice_canada", "monitor_nbr",
           "monitor_simah", "monitor_saudi_exchange", "monitor_qcb", "monitor_qfcl",
           "monitor_nca", "monitor_fema",
           "monitor_ffiec", "monitor_fincen", "monitor_fdic", "monitor_dfa"]
