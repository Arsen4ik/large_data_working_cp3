#!/usr/bin/env python3
"""Кликстрим магазина: воронка view → cart → purchase и подмешанная грязь.

Конфиг ищется по пути из аргумента. Без аргумента — events_config.yaml
в текущем каталоге, не рядом со скриптом.
"""

import csv
import random
import sys
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path

import yaml


COLUMNS = ["event_time", "user_id", "event_type", "product_id", "category", "price"]
TIME_FMT = "%Y-%m-%d %H:%M:%S"


def load_config(path: str) -> dict:
    # FileNotFoundError здесь намеренный: запуск из корня без аргумента
    # не должен тихо подхватить файл рядом со скриптом.
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def parse_time(text: str) -> datetime:
    return datetime.strptime(text, TIME_FMT)


def build_catalog(cfg: dict):
    categories = []
    for cat in cfg["catalog"]:
        products = [(p["id"], int(p["price"]), float(p["weight"])) for p in cat["products"]]
        categories.append(
            {
                "name": cat["category"],
                "view_weight": float(cat["view_weight"]),
                "products": products,
                "product_weights": [w for _, _, w in products],
            }
        )
    return categories


def pick_product(rng, categories):
    cat = rng.choices(categories, weights=[c["view_weight"] for c in categories], k=1)[0]
    product_id, price, _ = rng.choices(cat["products"], weights=cat["product_weights"], k=1)[0]
    return cat["name"], product_id, price


def generate_clean(cfg: dict, rng) -> list:
    categories = build_catalog(cfg)
    funnel = cfg["funnel"]
    cart_prob = float(funnel["cart_prob"])
    purchase_prob = float(funnel["purchase_prob"])
    boosts = {k: float(v) for k, v in funnel["category_cart_boost"].items()}
    session_weights = [float(w) for w in funnel["products_per_session_weights"]]
    n_products_choices = list(range(1, len(session_weights) + 1))

    start = parse_time(cfg["time"]["start"])
    end = parse_time(cfg["time"]["end"])
    span = int((end - start).total_seconds())
    n_users = int(cfg["volume"]["users"])
    n_sessions = int(cfg["volume"]["sessions"])

    rows = []
    for _ in range(n_sessions):
        user_id = f"u{rng.randrange(n_users):04d}"
        moment = start + timedelta(seconds=rng.randrange(span))
        n_products = rng.choices(n_products_choices, weights=session_weights, k=1)[0]
        for _product in range(n_products):
            category, product_id, price = pick_product(rng, categories)
            rows.append(
                {
                    "event_time": moment.strftime(TIME_FMT),
                    "user_id": user_id,
                    "event_type": "view",
                    "product_id": product_id,
                    "category": category,
                    "price": price,
                }
            )
            moment += timedelta(seconds=rng.randint(5, 180))
            p_cart = min(0.95, cart_prob * boosts.get(category, 1.0))
            if rng.random() >= p_cart:
                continue
            rows.append(
                {
                    "event_time": moment.strftime(TIME_FMT),
                    "user_id": user_id,
                    "event_type": "cart",
                    "product_id": product_id,
                    "category": category,
                    "price": price,
                }
            )
            moment += timedelta(seconds=rng.randint(10, 240))
            if rng.random() >= purchase_prob:
                continue
            rows.append(
                {
                    "event_time": moment.strftime(TIME_FMT),
                    "user_id": user_id,
                    "event_type": "purchase",
                    "product_id": product_id,
                    "category": category,
                    "price": price,
                }
            )
            moment += timedelta(seconds=rng.randint(5, 90))
    return rows


def blank(row: dict, field: str) -> None:
    row[field] = ""


def apply_mutation(row: dict, kind: str, rng, typo_variants: list) -> str:
    if kind == "empty_user_id":
        blank(row, "user_id")
        return kind
    if kind == "empty_price":
        blank(row, "price")
        return kind
    if kind == "negative_price":
        row["price"] = -abs(int(row["price"]))
        return kind
    if kind == "zero_price":
        row["price"] = 0
        return kind
    if kind == "typo":
        variant = rng.choice(typo_variants)
        row["event_type"] = variant
        return "typo_empty" if variant == "" else f"typo:{variant}"
    raise ValueError(kind)


def mix_dirt(rows: list, cfg: dict, rng):
    """Дубли — лишние копии. Остальная грязь садится на отдельные строки.

    Часть копий получает ещё одну порчу: они перестают быть полными дублями
    и доживают до следующих фильтров. Это и есть пересечение видов грязи.
    """
    n = len(rows)
    dirt = cfg["dirt"]
    n_dup = int(float(dirt["duplicates"]) * n)
    quotas = [
        ("empty_user_id", int(float(dirt["empty_user_id"]) * n)),
        ("empty_price", int(float(dirt["empty_price"]) * n)),
        ("negative_price", int(float(dirt["negative_price"]) * n)),
        ("zero_price", int(float(dirt["zero_price"]) * n)),
        ("typo", int(float(dirt["typos"]) * n)),
    ]
    need = sum(count for _, count in quotas)
    if n_dup > n or need > n + n_dup:
        raise SystemExit("доли dirt.* в сумме больше 1 — нечего портить")

    sources = rng.sample(range(n), n_dup)
    combined = list(rows)
    for src in sources:
        combined.append(deepcopy(rows[src]))

    victims = rng.sample(range(len(combined)), need)
    assignments = []
    for kind, count in quotas:
        assignments.extend([kind] * count)

    typo_variants = list(dirt["typo_variants"])
    detail = Counter()
    dirty_idx = set()

    for idx, kind in zip(victims, assignments):
        label = apply_mutation(combined[idx], kind, rng, typo_variants)
        detail[label] += 1
        dirty_idx.add(idx)

    # Копия перестаёт быть полным дублем, если испортили её или оригинал.
    both_dirty = 0
    copy_dirty = 0
    source_dirty = 0
    for offset, src in enumerate(sources):
        copy_is_dirty = (n + offset) in dirty_idx
        source_is_dirty = src in dirty_idx
        if copy_is_dirty and source_is_dirty:
            both_dirty += 1
        elif copy_is_dirty:
            copy_dirty += 1
        elif source_is_dirty:
            source_dirty += 1
    still_exact = n_dup - copy_dirty - source_dirty - both_dirty

    combined.sort(key=lambda r: (r["event_time"], r["user_id"], r["event_type"], r["product_id"]))
    stats = {
        "clean_rows": n,
        "duplicates": n_dup,
        "copy_dirty": copy_dirty,
        "source_dirty": source_dirty,
        "both_dirty": both_dirty,
        "still_exact": still_exact,
        "quotas": quotas,
        "detail": detail,
        "raw_types": Counter(r["event_type"] if r["event_type"] != "" else "<пусто>" for r in combined),
    }
    return combined, stats


def write_csv(path: Path, rows: list) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row[key] for key in COLUMNS})


def print_report(path: Path, rows: list, stats: dict) -> None:
    quotas = dict(stats["quotas"])
    detail = stats["detail"]
    typo_total = quotas["typo"]
    typo_empty = detail.get("typo_empty", 0)
    injected = (
        stats["duplicates"]
        + quotas["empty_user_id"]
        + quotas["empty_price"]
        + quotas["negative_price"]
        + quotas["zero_price"]
        + typo_total
    )
    print(f"файл: {path}")
    print(f"чистых событий до грязи: {stats['clean_rows']}")
    print(f"строк в файле: {len(rows)}")
    print("типы в сыром файле (вместе с опечатками):")
    for name, count in stats["raw_types"].most_common():
        print(f"  {name}: {count}")
    print("подмешано грязи:")
    print(f"  дубликаты строк: {stats['duplicates']}")
    print(f"  пустой user_id: {quotas['empty_user_id']}")
    print(f"  пустая цена: {quotas['empty_price']}")
    print(f"  отрицательная цена: {quotas['negative_price']}")
    print(f"  нулевая цена: {quotas['zero_price']}")
    print(f"  опечатки event_type: {typo_total} (из них пустой тип: {typo_empty})")
    named = ", ".join(
        f"{name}={count}" for name, count in sorted(detail.items()) if name.startswith("typo:")
    )
    print(f"  расшифровка опечаток: {named}")
    print(f"  всего подмешано (сумма видов, с пересечениями): {injected}")
    print(f"  дублей, где испорчена только копия: {stats['copy_dirty']}")
    print(f"  дублей, где испорчен только оригинал: {stats['source_dirty']}")
    print(f"  дублей, где испорчены и копия, и оригинал: {stats['both_dirty']}")
    print(f"  полных дублей осталось (их снимет dropDuplicates): {stats['still_exact']}")
    print(
        "пересечение ожидаемо: испорченный дубль — это одна строка с двумя видами грязи, "
        "очистка удалит её один раз, поэтому снятых строк меньше, чем сумма видов."
    )


def main() -> None:
    config_path = sys.argv[1] if len(sys.argv) > 1 else "events_config.yaml"
    cfg = load_config(config_path)
    rng = random.Random(int(cfg["seed"]))
    clean = generate_clean(cfg, rng)
    rows, stats = mix_dirt(clean, cfg, rng)
    out = Path(cfg.get("output", "data/events_full.csv"))
    write_csv(out, rows)
    print_report(out, rows, stats)


if __name__ == "__main__":
    main()
