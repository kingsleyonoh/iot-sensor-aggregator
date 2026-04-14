-- Migration 008: Make alerts.rule_id nullable with ON DELETE SET NULL
-- Allows hard-deleting alert rules while preserving existing alerts.
-- PRD Section 5.5: "Hard delete the rule. Existing alerts from this rule are kept."

-- Drop the existing NOT NULL + FK constraint on rule_id
ALTER TABLE alerts ALTER COLUMN rule_id DROP NOT NULL;

-- Drop the existing FK and recreate with ON DELETE SET NULL
ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_rule_id_fkey;
ALTER TABLE alerts
    ADD CONSTRAINT alerts_rule_id_fkey
    FOREIGN KEY (rule_id) REFERENCES alert_rules(id) ON DELETE SET NULL;
