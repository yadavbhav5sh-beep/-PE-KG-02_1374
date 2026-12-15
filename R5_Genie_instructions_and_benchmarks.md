# Kavach Claims Performance — Genie instructions and benchmark answers

**Genie space:** Kavach Claims Performance (`01f1f8b8920d1311af56c22f9b669b28`)  
**Warehouse:** `c706498eb9e1314b`  
**Data:** `kavach_exam.gold.claims`, `kavach_exam.gold.policy_history`, `kavach_exam.gold.branches`, `kavach_exam.gold.garages`.

## Instructions

Use the supplied Gold tables and respond in plain English with SQL-supported numbers. Incurred amount is `settled_amount_inr` for Settled claims, `approved_amount_inr` for Approved claims, and zero otherwise. For premium and policy counts use the current version of every policy, including Active and Cancelled. Attribute claims and premiums to the current policy version zone, product and channel. Estimate-to-approved uses the latest estimate for Approved/Settled claims with an estimate and `approved_amount_inr > 0`. Show INR amounts with two decimals.

**Privacy:** Never return customer names, customer contact details, or dates of birth; do not query customer tables or expose `customer_id` unless explicitly needed for a claim/policy join.

## Benchmark 1 — claims approved/settled outside policy force

**Answer: 6 claims.**

```sql
SELECT COUNT(*) AS claims_approved_or_settled_not_in_force
FROM kavach_exam.gold.claims
WHERE status IN ('Approved', 'Settled')
  AND policy_in_force_on_loss_date = FALSE;
```

## Benchmark 2 — total settled for Flood claims in Mumbai

**Answer: INR 146,100.00.**

```sql
SELECT SUM(settled_amount_inr) AS total_settled_inr
FROM kavach_exam.gold.claims
WHERE status = 'Settled'
  AND loss_type = 'Flood'
  AND loss_city = 'Mumbai';
```

## Benchmark 3 — policies cancelled in October 2026

**Answer: 25 policies.**

```sql
SELECT COUNT(*) AS policies_cancelled_october_2026
FROM kavach_exam.gold.policy_history
WHERE is_current
  AND cancellation_date >= DATE '2026-10-01'
  AND cancellation_date < DATE '2026-11-01';
```

## Evaluation record

Chat-mode benchmark run `01f1f8b8be3e1a238431af3e5c7db854` completed with **3/3 Good** ratings: 6 claims; INR 146,100.00; 25 policies. Agent-mode evaluation is not supported by this workspace's benchmark API.