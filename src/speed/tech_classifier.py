"""
Shared tech sub-category classifier.

Used by both the Spark stream processor and the PostgreSQL sink
to ensure consistent classification across the speed and serving layers.
"""

_TECH_CATEGORIES = {
    "AI":         {"ai", "llm", "gpt", "chatgpt", "gemini", "claude", "copilot",
                   "neural", "deep learning", "machine learning", "ml", "nlp",
                   "computer vision", "transformer", "diffusion", "stable diffusion",
                   "midjourney", "openai", "anthropic", "mistral", "llama", "rag",
                   "pytorch", "tensorflow", "huggingface", "inference", "embedding",
                   "finetuning", "fine-tun", "vibe cod"},
    "Cloud":      {"aws", "azure", "gcp", "cloud", "kubernetes", "k8s", "docker",
                   "serverless", "lambda", "s3", "ec2", "terraform", "cloudformation",
                   "microservice", "container", "helm", "istio", "eks", "aks", "gke",
                   "iaas", "paas", "saas"},
    "Security":   {"cybersecurity", "security", "hack", "breach", "vulnerability",
                   "cve", "exploit", "ransomware", "malware", "phishing", "zero-day",
                   "ssl", "tls", "encryption", "firewall", "infosec", "soc", "pentest",
                   "zero trust", "2fa", "mfa", "owasp"},
    "Blockchain": {"blockchain", "crypto", "bitcoin", "ethereum", "defi", "nft",
                   "web3", "solidity", "smart contract", "dao", "dapp", "solana",
                   "polygon", "metamask", "binance", "altcoin", "stablecoin", "cbdc"},
    "WebDev":     {"react", "vue", "angular", "nextjs", "typescript", "javascript",
                   "css", "html", "frontend", "backend", "api", "rest", "graphql",
                   "node", "django", "fastapi", "laravel", "tailwind", "vercel",
                   "svelte", "shadcn", "htmx", "remix", "bun", "deno", "webdev"},
    "Mobile":     {"ios", "android", "swift", "kotlin", "flutter", "react native",
                   "mobile", "app store", "play store", "swiftui", "jetpack",
                   "expo", "xcode", "iphone", "apk"},
    "Hardware":   {"gpu", "cpu", "nvidia", "amd", "intel", "chip", "semiconductor",
                   "raspberry pi", "arduino", "arm", "risc-v", "m1", "m2", "m3", "m4",
                   "silicon", "benchmark", "overcloc", "pcb", "fpga", "asic"},
    "DevOps":     {"devops", "sre", "ci/cd", "cicd", "deployment", "pipeline",
                   "jenkins", "github actions", "monitoring", "prometheus", "grafana",
                   "elk", "ansible", "puppet", "chef", "incident", "pagerduty",
                   "datadog", "opentelemetry", "fluentd", "rollback", "helm", "argo"},
}


def classify_tech(text: str) -> str:
    """Classify a tech post into AI/Cloud/Security/Blockchain/WebDev/Mobile/Hardware/DevOps/Other."""
    if not text:
        return "Other"
    t = text.lower()
    scores = {cat: sum(1 for kw in kws if kw in t) for cat, kws in _TECH_CATEGORIES.items()}
    best = max(scores, key=scores.get)
    return best if scores[best] > 0 else "Other"
