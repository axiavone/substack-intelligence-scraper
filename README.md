# Substack Intelligence & Newsletter Scraper

Extract structured newsletter archives, clean LLM/RAG-ready Markdown, creator profiles, public sponsor emails, social handles, and reader comments from **any Substack handle, `*.substack.com` URL, or custom newsletter domain** — with zero browser overhead (runs comfortably in 256 MB RAM).

---

## Why Use This Actor?

- **Full Archive Pagination**: Bypasses Substack's 12-post homepage limit via `/api/v1/archive` pagination (up to 5,000 posts per publication) with automatic `/feed` RSS XML fallback if JSON endpoints are blocked.
- **Universal Input Normalization**: Pass bare handles (`"noahpinion"`), `*.substack.com` URLs, `substack.com/@handle` profiles, or custom domains (`"https://www.lennysnewsletter.com"`, `"stratechery.com"`).
- **LLM & RAG-Ready Markdown**: Pure-Python BeautifulSoup HTML-to-Markdown converter strips tracking pixels, subscribe forms, and scripts while preserving headings, lists, links, blockquotes, and fenced code blocks.
- **Creator & Sponsor Intelligence**: Parses `/about` pages to extract publication taglines, author bios, social profiles (X/Twitter, LinkedIn, YouTube, website), and public business/sponsor emails (automatically filtering out `noreply`, `substack.com`, and `sentry.io` addresses).
- **Incremental Monitor Mode**: Enable `onlyNewPosts` to store a per-publication cursor in the Apify Key-Value Store so scheduled runs only fetch and bill for newly published issues.
- **Direct-First Cost Control**: Uses direct HTTP with polite concurrency (max 2 requests/domain), jittered delays, and exponential backoff on HTTP 429/5xx. Apify Proxy is only invoked as a fallback when direct HTTP receives HTTP 403 or repeated 429 responses and proxy is configured.

---

## Honest Paywall Disclosure

This Actor **does not bypass paywalls, steal session cookies, or access subscriber-only content**.

- Every post record transparently sets `audience` (`"everyone"` | `"only_paid"` | `"founding"`) and `isPaywalled` (`true` | `false`).
- For public posts (`"everyone"`), the Actor fetches the complete HTML body and converts it into full Markdown and plain text.
- For paid-only or founding posts, the Actor returns full metadata plus the publicly visible preview text cleanly without failing — and bills at the lower `post-metadata` rate ($0.001) instead of `post-full-content` ($0.002).

---

## Pay-Per-Event Pricing

Fair, transparent billing: you are **never charged** for 404, failed, or empty publications, and each post is charged **at most one event** (never double-charged).

| Event Key | What You Get | Price / Event | Price / 1,000 |
| :--- | :--- | ---: | ---: |
| `post-metadata` | Post metadata (or paywalled post with public preview) | $0.0010 | $1.00 |
| `post-full-content` | Public post with full LLM/RAG Markdown & plain text | $0.0020 | $2.00 |
| `creator-profile` | Publication `/about` intelligence, author bios, emails & socials | $0.0040 | $4.00 |
| `post-comment` | Individual reader comment record | $0.0004 | $0.40 |

---

## Input Example

```json
{
  "publications": [
    "noahpinion",
    "https://www.lennysnewsletter.com"
  ],
  "maxPostsPerPublication": 25,
  "includeFullContent": true,
  "includeCreatorProfile": true,
  "includeComments": false,
  "maxCommentsPerPost": 20,
  "onlyNewPosts": false,
  "publishedAfter": "2025-01-01",
  "resetCursor": false,
  "proxyConfiguration": {
    "useApifyProxy": false
  }
}
```

---

## Output Examples

All items are emitted to the default Apify Dataset with a `recordType` discriminator (`"post"`, `"creator_profile"`, or `"comment"`) and deduplicated per run.

### Post Record (`recordType: "post"`)

```json
{
  "recordType": "post",
  "publication": "www.lennysnewsletter.com",
  "postId": "148293012",
  "slug": "how-to-build-an-ai-product-strategy",
  "title": "How to Build an AI Product Strategy",
  "subtitle": "Practical lessons from 40 product leaders shipping AI features.",
  "authors": ["Lenny Rachitsky"],
  "audience": "everyone",
  "isPaywalled": false,
  "contentScope": "full_content",
  "publishedAt": "2026-02-14T14:00:00+00:00",
  "likes": 412,
  "comments": 38,
  "wordCount": 2410,
  "url": "https://www.lennysnewsletter.com/p/how-to-build-an-ai-product-strategy",
  "previewText": "Practical lessons from 40 product leaders shipping AI features.",
  "markdown": "## Key Takeaways\n\n1. Start with evals before prompts...",
  "plainText": "Key Takeaways\n1. Start with evals before prompts...",
  "source": "archive_api"
}
```

### Creator Profile Record (`recordType: "creator_profile"`)

```json
{
  "recordType": "creator_profile",
  "publication": "www.lennysnewsletter.com",
  "publicationName": "Lenny's Newsletter",
  "title": "Lenny's Newsletter — Creator Profile",
  "tagline": "A weekly advice column about building product, driving growth, and accelerating your career.",
  "audience": "everyone",
  "publishedAt": "2026-02-15T09:30:00+00:00",
  "likes": 0,
  "comments": 0,
  "url": "https://www.lennysnewsletter.com/about",
  "authors": [
    {
      "name": "Lenny Rachitsky",
      "handle": "lenny",
      "bio": "Former product lead at Airbnb. Author & podcast host.",
      "photoUrl": "https://substackcdn.com/image/..."
    }
  ],
  "emails": ["sponsors@lennysnewsletter.com"],
  "socialLinks": {
    "twitter": "https://x.com/lennysan",
    "linkedin": "https://www.linkedin.com/in/lennyrachitsky",
    "youtube": "https://www.youtube.com/@LennysPodcast"
  }
}
```

---

## Integrations: MCP, n8n, Make & SDKs

### Model Context Protocol (Apify MCP Server)

Connect this Actor directly to Claude Desktop, Cursor, or any MCP-compatible AI agent using the official Apify MCP server:

```json
{
  "mcpServers": {
    "apify": {
      "command": "npx",
      "args": [
        "-y",
        "@apify/actors-mcp-server",
        "--actors",
        "YOUR_USERNAME/substack-intelligence-scraper"
      ],
      "env": {
        "APIFY_TOKEN": "YOUR_APIFY_API_TOKEN"
      }
    }
  }
}
```

Once connected, prompt your agent:
> *"Fetch the 10 latest public posts from noahpinion and lennysnewsletter.com in Markdown and summarize recurring themes."*

### n8n & Make.com

1. Add the **Apify — Run Actor** node (n8n) or **Apify — Run an Actor** module (Make).
2. Select `substack-intelligence-scraper` and pass `onlyNewPosts: true` on a daily or hourly schedule.
3. Follow with **Apify — Get Dataset Items** and route `markdown` fields directly into Notion, Pinecone/Qdrant vector stores, Slack digests, or CRM enrichment workflows.

### Python Client

```python
from apify_client import ApifyClient

client = ApifyClient("YOUR_APIFY_TOKEN")
run = client.actor("YOUR_USERNAME/substack-intelligence-scraper").call(
    run_input={
        "publications": ["noahpinion", "https://www.lennysnewsletter.com"],
        "maxPostsPerPublication": 10,
        "includeFullContent": True,
        "includeCreatorProfile": True,
    }
)
items = list(client.dataset(run["defaultDatasetId"]).iterate_items())
```
