# Kavach Claims Performance — questions 1 to 4

## 1. Loss ratio of each zone

| Zone | Loss ratio |
|---|---:|
| East | 29.80% |
| North | 32.32% |
| South | 23.88% |
| West | 27.14% |

```sql
WITH current_policies AS (
  SELECT p.policy_no, p.premium_inr, b.zone
  FROM kavach_exam.gold.policy_history p
  JOIN kavach_exam.gold.branches b ON p.branch_code = b.branch_code
  WHERE p.is_current
), claim_totals AS (
  SELECT policy_no, SUM(incurred_amount_inr) AS incurred
  FROM kavach_exam.gold.claims GROUP BY policy_no
)
SELECT p.zone,
       ROUND(100.0 * SUM(COALESCE(c.incurred, 0)) / SUM(p.premium_inr), 2) AS loss_ratio_pct
FROM current_policies p
LEFT JOIN claim_totals c ON p.policy_no = c.policy_no
GROUP BY p.zone ORDER BY p.zone;
```

## 2. Median intimation-to-settlement days by loss type

Median days are calculated for Settled claims with a settlement duration.

| Loss type | Median days |
|---|---:|
| Accident | 24 |
| Fire | 28 |
| Flood | 27.5 |
| Glass Breakage | 23 |

```sql
SELECT loss_type, MEDIAN(intimation_to_settlement_days) AS median_days
FROM kavach_exam.gold.claims
WHERE status = 'Settled'
  AND intimation_to_settlement_days IS NOT NULL
GROUP BY loss_type ORDER BY loss_type;
```

## 3. Five garages with highest average estimate-to-approved ratio (at least five qualifying claims)

Qualifying claims are Approved or Settled with a latest estimate and a positive approved amount. The average is the unrounded mean of claim-level percentage ratios.

| Rank | Garage | Garage ID | Avg ratio | Qualifying claims |
|---:|---|---|---:|---:|
| 1 | Ahmedabad Car Point 15 | G015 | 162.3254% | 11 |
| 2 | Bhubaneswar Car Point 23 | G023 | 142.6193% | 12 |
| 3 | Bengaluru Car Point 7 | G007 | 140.7025% | 9 |
| 4 | Bengaluru Car Point 31 | G031 | 136.1099% | 14 |
| 5 | Mumbai Motor Works 25 | G025 | 117.4097% | 9 |

```sql
WITH eligible AS (
  SELECT claim_no, garage_id,
         100.0 * latest_estimate_total_inr / approved_amount_inr AS ratio_pct
  FROM kavach_exam.gold.claims
  WHERE status IN ('Approved', 'Settled')
    AND latest_estimate_total_inr IS NOT NULL
    AND approved_amount_inr IS NOT NULL
    AND approved_amount_inr > 0
), ranked AS (
  SELECT c.garage_id, g.garage_name,
         AVG(c.ratio_pct) AS avg_ratio_pct, COUNT(*) AS qualifying_claims
  FROM eligible c
  JOIN kavach_exam.gold.garages g ON c.garage_id = g.garage_id
  GROUP BY c.garage_id, g.garage_name
  HAVING COUNT(*) >= 5
)
SELECT garage_id, garage_name, avg_ratio_pct, qualifying_claims,
       ROW_NUMBER() OVER (ORDER BY avg_ratio_pct DESC, garage_id) AS rank
FROM ranked
ORDER BY avg_ratio_pct DESC LIMIT 5;
```

## 4. Claim frequency for each channel and product

| Product | Channel | Policies | Claims | Claim frequency |
|---|---|---:|---:|---:|
| Comprehensive | Agent | 1,619 | 287 | 17.73% |
| Comprehensive | Bancassurance | 659 | 120 | 18.21% |
| Comprehensive | Online | 952 | 165 | 17.33% |
| Standalone OD | Agent | 410 | 91 | 22.20% |
| Standalone OD | Bancassurance | 141 | 31 | 21.99% |
| Standalone OD | Online | 239 | 67 | 28.03% |
| Third Party | Agent | 682 | 0 | 0.00% |
| Third Party | Bancassurance | 266 | 0 | 0.00% |
| Third Party | Online | 417 | 0 | 0.00% |

```sql
WITH p AS (
  SELECT product, channel, COUNT(*) AS policies
  FROM kavach_exam.gold.policy_history
  WHERE is_current GROUP BY product, channel
), c AS (
  SELECT p.product, p.channel, COUNT(*) AS claims
  FROM kavach_exam.gold.claims c0
  JOIN kavach_exam.gold.policy_history p
    ON c0.policy_no = p.policy_no AND p.is_current
  GROUP BY p.product, p.channel
)
SELECT p.product, p.channel, p.policies, COALESCE(c.claims, 0) AS claims,
       ROUND(100.0 * COALESCE(c.claims, 0) / p.policies, 2) AS claim_frequency_pct
FROM p LEFT JOIN c ON p.product = c.product AND p.channel = c.channel
ORDER BY p.product, p.channel;
```