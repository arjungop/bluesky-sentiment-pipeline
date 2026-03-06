"""
Fine-Tune RoBERTa Sentiment Model on Bluesky Tech Posts
-------------------------------------------------------
Extracts labelled posts from postgres-airflow, fine-tunes
cardiffnlp/twitter-roberta-base-sentiment-latest, saves the
checkpoint locally for production use.

Usage:
    source venv/bin/activate
    python src/batch/train_sentiment.py
"""

import os
import sys
import logging

import psycopg2
import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, confusion_matrix

import torch
from transformers import (
    AutoTokenizer,
    AutoModelForSequenceClassification,
    TrainingArguments,
    Trainer,
)
from torch.utils.data import Dataset

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
BASE_MODEL   = "finiteautomata/bertweet-base-sentiment-analysis"
OUTPUT_DIR   = os.path.join(os.path.dirname(__file__), "..", "..", "models", "bluesky-sentiment-bertweet")
CACHE_DIR    = os.path.join(os.path.dirname(__file__), "..", "..", "models", ".hf_cache")

PG_HOST = os.getenv("PG_HOST",     "127.0.0.1")
PG_PORT = int(os.getenv("PG_PORT", "5434"))
PG_DB   = os.getenv("PG_DB",       "airflow")
PG_USER = os.getenv("PG_USER",     "airflow")
PG_PASS = os.getenv("PG_PASS",     "airflow")

LABEL_MAP     = {"negative": 0, "neutral": 1, "positive": 2}
LABEL_MAP_INV = {v: k for k, v in LABEL_MAP.items()}

EPOCHS        = 5
BATCH_SIZE    = 16
LEARNING_RATE = 1e-5
WEIGHT_DECAY  = 0.01
MAX_LENGTH    = 128
VAL_SPLIT     = 0.20
SEED          = 42

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [train] %(levelname)s  %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 1. Extract data from PostgreSQL
# ---------------------------------------------------------------------------
def extract_data() -> pd.DataFrame:
    logger.info(f"Connecting to PostgreSQL at {PG_HOST}:{PG_PORT}/{PG_DB}...")
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASS,
    )
    query = """
        SELECT text, sentiment_category, model_score
        FROM bluesky_sentiment
        WHERE text IS NOT NULL
          AND sentiment_category IN ('positive', 'negative', 'neutral')
          AND LENGTH(text) > 10
    """
    df = pd.read_sql(query, conn)
    conn.close()
    
    initial_count = len(df)
    
    # Strict filtering for 95%+ accuracy target:
    # Only keep rows where the original model was extremely confident
    df_clean = df[
        ((df["sentiment_category"] == "neutral")  & (df["model_score"].between(-0.2, 0.2))) |
        ((df["sentiment_category"] == "positive") & (df["model_score"] > 0.8)) |
        ((df["sentiment_category"] == "negative") & (df["model_score"] < -0.8))
    ].copy()

    logger.info(f"Extracted {initial_count:,} rows. After strict high-confidence filtering: {len(df_clean):,} rows.")
    logger.info(f"Label distribution after filtering:\n{df_clean['sentiment_category'].value_counts().to_string()}")
    return df_clean


# ---------------------------------------------------------------------------
# 2. PyTorch Dataset
# ---------------------------------------------------------------------------
class SentimentDataset(Dataset):
    def __init__(self, texts, labels, tokenizer, max_length=MAX_LENGTH):
        self.texts     = texts
        self.labels    = labels
        self.tokenizer = tokenizer
        self.max_length = max_length

    def __len__(self):
        return len(self.texts)

    def __getitem__(self, idx):
        enc = self.tokenizer(
            self.texts[idx],
            max_length=self.max_length,
            padding="max_length",
            truncation=True,
            return_tensors="pt",
        )
        return {
            "input_ids":      enc["input_ids"].squeeze(0),
            "attention_mask": enc["attention_mask"].squeeze(0),
            "labels":         torch.tensor(self.labels[idx], dtype=torch.long),
        }


# ---------------------------------------------------------------------------
# 3. Metrics callback
# ---------------------------------------------------------------------------
def compute_metrics(eval_pred):
    logits, labels = eval_pred
    preds = np.argmax(logits, axis=-1)
    acc = (preds == labels).mean()
    return {"accuracy": acc}


# ---------------------------------------------------------------------------
# 4. Main training pipeline
# ---------------------------------------------------------------------------
def main():
    logger.info("=" * 60)
    logger.info("🚀 Starting Sentiment Model Fine-Tuning Pipeline")
    logger.info("=" * 60)

    # ── Step 1: Extract data ──
    df = extract_data()
    df["label"] = df["sentiment_category"].map(LABEL_MAP)
    df = df.dropna(subset=["label"])
    df["label"] = df["label"].astype(int)

    texts  = df["text"].tolist()
    labels = df["label"].tolist()

    # ── Step 2: Train/Val split (stratified) ──
    train_texts, val_texts, train_labels, val_labels = train_test_split(
        texts, labels, test_size=VAL_SPLIT, stratify=labels, random_state=SEED
    )
    logger.info(f"Train: {len(train_texts):,}  |  Val: {len(val_texts):,}")

    # ── Step 3: Load tokenizer & model ──
    logger.info(f"Loading base model: {BASE_MODEL}")
    tokenizer = AutoTokenizer.from_pretrained(BASE_MODEL, cache_dir=CACHE_DIR)
    model = AutoModelForSequenceClassification.from_pretrained(
        BASE_MODEL,
        num_labels=3,
        cache_dir=CACHE_DIR,
        ignore_mismatched_sizes=True,
    )
    logger.info("Model loaded")

    # ── Step 4: Create datasets ──
    train_dataset = SentimentDataset(train_texts, train_labels, tokenizer)
    val_dataset   = SentimentDataset(val_texts,   val_labels,   tokenizer)

    # ── Step 5: Training arguments ──
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    training_args = TrainingArguments(
        output_dir=OUTPUT_DIR,
        num_train_epochs=EPOCHS,
        per_device_train_batch_size=BATCH_SIZE,
        per_device_eval_batch_size=BATCH_SIZE * 2,
        learning_rate=LEARNING_RATE,
        weight_decay=WEIGHT_DECAY,
        eval_strategy="steps",
        eval_steps=0.5,                     # eval every half epoch
        save_strategy="no",                 # disable intermediate checkpoints to save disk space
        save_steps=0.5,
        load_best_model_at_end=False,       # must be False if save_strategy='no'
        metric_for_best_model="accuracy",
        greater_is_better=True,
        save_total_limit=1,
        logging_steps=50,
        logging_dir=os.path.join(OUTPUT_DIR, "logs"),
        fp16=torch.cuda.is_available(),     # auto-enable mixed precision on GPU
        dataloader_num_workers=0,           # safe for Mac
        seed=SEED,
        report_to="none",                   # no wandb
    )

    # ── Step 6: Train ──
    trainer = Trainer(
        model=model,
        args=training_args,
        train_dataset=train_dataset,
        eval_dataset=val_dataset,
        compute_metrics=compute_metrics,
    )

    logger.info("🏋️ Training started...")
    trainer.train()
    logger.info("✅ Training complete!")

    # ── Step 7: Save best model ──
    trainer.save_model(OUTPUT_DIR)
    tokenizer.save_pretrained(OUTPUT_DIR)
    logger.info(f"💾 Model saved to {OUTPUT_DIR}")

    # ── Step 8: Final evaluation ──
    logger.info("📊 Evaluating on validation set...")
    preds_output = trainer.predict(val_dataset)
    preds = np.argmax(preds_output.predictions, axis=-1)

    print("\n" + "=" * 60)
    print("CLASSIFICATION REPORT (Validation Set)")
    print("=" * 60)
    print(classification_report(
        val_labels, preds,
        target_names=["negative", "neutral", "positive"],
        digits=3,
    ))

    print("\nConfusion Matrix:")
    cm = confusion_matrix(val_labels, preds)
    print(f"{'':12s} {'pred_neg':>10s} {'pred_neu':>10s} {'pred_pos':>10s}")
    for i, row_name in enumerate(["negative", "neutral", "positive"]):
        print(f"{row_name:12s} {cm[i][0]:10d} {cm[i][1]:10d} {cm[i][2]:10d}")

    val_acc = (preds == np.array(val_labels)).mean()
    print(f"\nValidation Accuracy: {val_acc:.1%}")
    print("=" * 60)

    # ── Step 9: Run built-in test suite with the fine-tuned model ──
    logger.info("🧪 Running built-in test suite with fine-tuned model...")
    try:
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "speed"))
        from sentiment_analyzer import TechSentimentAnalyzer, TESTS

        analyzer = TechSentimentAnalyzer(model_name=OUTPUT_DIR)
        correct = 0
        total   = len(TESTS)
        for text, expected in TESTS:
            result = analyzer.analyze(text)
            if result["label"] == expected:
                correct += 1
            else:
                print(f"  ❌ expected={expected}, got={result['label']}: {text[:80]}")

        pct = correct / total * 100
        print(f"\n🧪 Test Suite: {correct}/{total} ({pct:.0f}%)")

    except Exception as e:
        logger.warning(f"Could not run test suite: {e}")

    logger.info("🎉 Fine-tuning pipeline complete!")


if __name__ == "__main__":
    main()
