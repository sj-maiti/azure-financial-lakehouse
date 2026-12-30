INSERT dbo.customer_events(customer_id,sequence,segment,effective_at) VALUES
('C001',2,'GOLD','2026-12-02'),('C001',3,'PREMIUM','2026-12-03'),(' ',1,'RETAIL','2026-12-01');
INSERT dbo.transaction_events(transaction_id,sequence,customer_id,branch_id,amount,currency,event_at) VALUES
('T001',2,'C001','B01',125,'INR','2026-12-01T10:00:00'),('T002',1,'C002','B01',200,'INR','2026-12-01T10:00:00'),('T004',1,'C002','B02',-25,'INR','2026-12-01T10:00:00'),('T005',1,'C001','B02',75,'INR','2026-12-02T10:00:00');
