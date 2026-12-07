-- Idempotent seed data for Simple Banking Transfer System
INSERT INTO accounts (account_id, owner_name, email, balance, currency, status)
VALUES
    ('11111111-1111-1111-1111-111111111111', 'Alice Hassan',   'alice@example.com',   10000.00, 'EGP', 'ACTIVE'),
    ('22222222-2222-2222-2222-222222222222', 'Bob Mansour',    'bob@example.com',     10000.00, 'EGP', 'ACTIVE'),
    ('33333333-3333-3333-3333-333333333333', 'Carol Ibrahim',  'carol@example.com',   10000.00, 'EGP', 'ACTIVE'),
    ('44444444-4444-4444-4444-444444444444', 'David Adel',     'david@example.com',   10000.00, 'EGP', 'ACTIVE'),
    ('55555555-5555-5555-5555-555555555555', 'Eve Nabil',      'eve@example.com',      5000.00, 'EGP', 'ACTIVE')
ON CONFLICT (email) DO NOTHING;
