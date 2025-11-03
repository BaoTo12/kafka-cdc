-- Insert seed users and orders for PoC.
INSERT INTO users (id, name, region) VALUES
('11111111-1111-1111-1111-111111111111', 'Alice', 'ap-southeast-1'),
('22222222-2222-2222-2222-222222222222', 'Bob', 'eu-west-1');

INSERT INTO orders (id, user_id, amount, currency, status) VALUES
('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', '11111111-1111-1111-1111-111111111111', 120.50, 'USD', 'PAID'),
('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', '22222222-2222-2222-2222-222222222222', 250.00, 'USD', 'PAID'),
('cccccccc-cccc-cccc-cccc-cccccccccccc', '11111111-1111-1111-1111-111111111111', 75.00, 'USD', 'CREATED');
