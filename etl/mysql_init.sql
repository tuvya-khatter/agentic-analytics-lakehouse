-- MySQL initialization script for Aurora Serverless v2
-- Returns Fraud Analytics - Tracks customer return abuse patterns
-- Note: Payment fraud data is generated separately via payment-data-generator.py to Kinesis

-- Create customers table with return tracking (shared across both fraud types)
CREATE TABLE IF NOT EXISTS customers (
    customer_id INT AUTO_INCREMENT PRIMARY KEY,
    first_name VARCHAR(50) NOT NULL,
    last_name VARCHAR(50) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    phone VARCHAR(20),
    address VARCHAR(200),
    city VARCHAR(50),
    state VARCHAR(50),
    zip_code VARCHAR(10),
    country VARCHAR(50) DEFAULT 'USA',
    
    -- Return abuse tracking fields
    loyalty_tier VARCHAR(20) DEFAULT 'Bronze',
    total_purchases INT DEFAULT 0,
    total_returns INT DEFAULT 0,
    return_rate DECIMAL(5,2) DEFAULT 0.00,
    lifetime_value DECIMAL(10,2) DEFAULT 0.00,
    
    -- Risk scoring
    fraud_risk_score INT DEFAULT 0,
    account_status VARCHAR(20) DEFAULT 'active',
    last_fraud_check TIMESTAMP NULL,
    suspicious_activity_count INT DEFAULT 0,
    
    -- Timestamps
    registration_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Create orders table
CREATE TABLE IF NOT EXISTS orders (
    order_id INT AUTO_INCREMENT PRIMARY KEY,
    customer_id INT,
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    total_amount DECIMAL(10,2) NOT NULL,
    status VARCHAR(20) DEFAULT 'pending',
    shipping_address VARCHAR(200),
    has_return BOOLEAN DEFAULT FALSE,
    return_count INT DEFAULT 0,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
);

-- Create products table with return tracking
CREATE TABLE IF NOT EXISTS products (
    product_id INT AUTO_INCREMENT PRIMARY KEY,
    product_name VARCHAR(100) NOT NULL,
    category VARCHAR(50),
    price DECIMAL(10,2) NOT NULL,
    description TEXT,
    stock_quantity INT DEFAULT 0,
    
    -- Return tracking
    total_sold INT DEFAULT 0,
    total_returned INT DEFAULT 0,
    return_rate DECIMAL(5,2) DEFAULT 0.00,
    
    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Create order_items table
CREATE TABLE IF NOT EXISTS order_items (
    order_item_id INT AUTO_INCREMENT PRIMARY KEY,
    order_id INT,
    product_id INT,
    quantity INT NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    total_price DECIMAL(10,2) NOT NULL,
    is_returned BOOLEAN DEFAULT FALSE,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    FOREIGN KEY (order_id) REFERENCES orders(order_id),
    FOREIGN KEY (product_id) REFERENCES products(product_id)
);

-- Create returns table for detailed return tracking
-- NOTE: This tracks RETURN FRAUD (wardrobing, serial returners, refund abuse)
-- Payment fraud data is separate - see payment-data-generator.py for payment fraud transactions
CREATE TABLE IF NOT EXISTS returns (
    return_id INT AUTO_INCREMENT PRIMARY KEY,
    order_id INT,
    customer_id INT,
    product_id INT,
    return_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    return_reason VARCHAR(100),
    return_category VARCHAR(50),  -- 'legitimate', 'buyer_remorse', 'serial_returner', 'fraud'
    refund_amount DECIMAL(10,2),
    restocking_fee DECIMAL(10,2) DEFAULT 0.00,
    return_status VARCHAR(20) DEFAULT 'pending',
    days_since_purchase INT,
    product_condition VARCHAR(50),  -- 'unopened', 'opened', 'damaged', 'missing_parts'
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    FOREIGN KEY (order_id) REFERENCES orders(order_id),
    FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
    FOREIGN KEY (product_id) REFERENCES products(product_id)
);

-- Insert sample customers (1-100 to match payment generator range)
-- Focus on customers with different return patterns

INSERT IGNORE INTO customers (customer_id, first_name, last_name, email, phone, address, city, state, zip_code, 
                               loyalty_tier, total_purchases, total_returns, return_rate, lifetime_value, 
                               fraud_risk_score, account_status, suspicious_activity_count) VALUES
-- HIGH-RISK RETURN ABUSERS (Customer 47, 23, 12)
-- NOTE: These same customer IDs also appear in payment fraud transactions (payment-data-generator.py)
-- This allows correlation analysis between return fraud and payment fraud patterns
(47, 'Sam', 'Parker', 'sam.parker@email.com', '555-0147', '980 Maple St', 'Omaha', 'NE', '68101',
 'Silver', 19, 8, 42.10, 12450.00, 85, 'under_review', 3),

(23, 'Ulysses', 'Lewis', 'ulysses.lewis@email.com', '555-0123', '346 Elm Way', 'Fort Worth', 'TX', '76101',
 'Bronze', 20, 12, 60.00, 8900.00, 75, 'active', 2),

(12, 'Julia', 'Thomas', 'julia.thomas@email.com', '555-0112', '963 Oak Dr', 'Las Vegas', 'NV', '89101',
 'Bronze', 15, 9, 60.00, 5600.00, 70, 'active', 2),

-- MEDIUM-RISK CUSTOMERS (Customer 34, 56, 78)
(34, 'Faith', 'Scott', 'faith.scott@email.com', '555-0134', '557 Birch Ave', 'Portland', 'OR', '97202',
 'Silver', 25, 7, 28.00, 15200.00, 45, 'active', 1),

(56, 'Bella', 'Cook', 'bella.cook@email.com', '555-0156', '999 Maple Pl', 'Honolulu', 'HI', '96801',
 'Gold', 30, 6, 20.00, 22500.00, 30, 'active', 0),

(78, 'Yan', 'Wood', 'yan.wood@email.com', '555-0178', '421 Cedar Pl', 'Chula Vista', 'CA', '91910',
 'Silver', 22, 5, 22.73, 18900.00, 35, 'active', 1),

-- VIP CUSTOMERS (Low return rates - Customer 89, 5, 91)
(89, 'Jay', 'Flores', 'jay.flores@email.com', '555-0189', '632 Spruce Ave', 'Chandler', 'AZ', '85224',
 'Platinum', 60, 2, 3.33, 45000.00, 10, 'active', 0),

(5, 'Charlie', 'Brown', 'charlie.brown@email.com', '555-0105', '654 Maple Ave', 'Denver', 'CO', '80202',
 'Platinum', 55, 3, 5.45, 38500.00, 10, 'active', 0),

(91, 'Leo', 'Butler', 'leo.butler@email.com', '555-0191', '834 Aspen Dr', 'Glendale', 'AZ', '85301',
 'Gold', 45, 4, 8.89, 32000.00, 15, 'active', 0),

-- REGULAR CUSTOMERS (Normal return rates - Customer 1-10)
(1, 'John', 'Doe', 'john.doe@email.com', '555-0101', '123 Main St', 'Seattle', 'WA', '98101',
 'Gold', 35, 4, 11.43, 28000.00, 20, 'active', 0),

(2, 'Jane', 'Smith', 'jane.smith@email.com', '555-0102', '456 Oak Ave', 'Portland', 'OR', '97201',
 'Silver', 28, 3, 10.71, 19500.00, 20, 'active', 0),

(3, 'Bob', 'Johnson', 'bob.johnson@email.com', '555-0103', '789 Pine St', 'San Francisco', 'CA', '94102',
 'Silver', 30, 5, 16.67, 21000.00, 25, 'active', 0),

(4, 'Alice', 'Williams', 'alice.williams@email.com', '555-0104', '321 Elm St', 'Los Angeles', 'CA', '90210',
 'Gold', 40, 3, 7.50, 35000.00, 15, 'active', 0),

(6, 'Diana', 'Miller', 'diana.miller@email.com', '555-0106', '987 Cedar Ln', 'Austin', 'TX', '73301',
 'Silver', 25, 4, 16.00, 18000.00, 25, 'active', 0),

(7, 'Edward', 'Davis', 'edward.davis@email.com', '555-0107', '147 Birch St', 'Phoenix', 'AZ', '85001',
 'Bronze', 18, 2, 11.11, 12000.00, 20, 'active', 0),

(8, 'Fiona', 'Wilson', 'fiona.wilson@email.com', '555-0108', '258 Spruce Ave', 'Miami', 'FL', '33101',
 'Silver', 32, 4, 12.50, 24000.00, 20, 'active', 0),

(9, 'George', 'Moore', 'george.moore@email.com', '555-0109', '369 Willow Dr', 'Chicago', 'IL', '60601',
 'Gold', 38, 3, 7.89, 29000.00, 15, 'active', 0),

(10, 'Helen', 'Taylor', 'helen.taylor@email.com', '555-0110', '741 Aspen Way', 'Boston', 'MA', '02101',
 'Silver', 27, 3, 11.11, 20000.00, 20, 'active', 0);

-- Additional customers (11-100) with varying return patterns
-- Simplified for brevity - in production, all 100 would have realistic data
INSERT IGNORE INTO customers (customer_id, first_name, last_name, email, phone, address, city, state, zip_code) VALUES
(11, 'Ian', 'Anderson', 'ian.anderson@email.com', '555-0111', '852 Maple St', 'New York', 'NY', '10001'),
(13, 'Kevin', 'Jackson', 'kevin.jackson@email.com', '555-0113', '159 Pine Ave', 'Atlanta', 'GA', '30301'),
(14, 'Laura', 'White', 'laura.white@email.com', '555-0114', '357 Elm Blvd', 'Dallas', 'TX', '75201'),
(15, 'Michael', 'Harris', 'michael.harris@email.com', '555-0115', '468 Cedar Ct', 'Houston', 'TX', '77001'),
(16, 'Nancy', 'Martin', 'nancy.martin@email.com', '555-0116', '579 Birch Pl', 'Philadelphia', 'PA', '19101'),
(17, 'Oscar', 'Thompson', 'oscar.thompson@email.com', '555-0117', '680 Spruce Rd', 'San Diego', 'CA', '92101'),
(18, 'Paula', 'Garcia', 'paula.garcia@email.com', '555-0118', '791 Willow St', 'San Antonio', 'TX', '78201'),
(19, 'Quinn', 'Martinez', 'quinn.martinez@email.com', '555-0119', '802 Aspen Ave', 'Phoenix', 'AZ', '85002'),
(20, 'Rachel', 'Robinson', 'rachel.robinson@email.com', '555-0120', '913 Maple Dr', 'Jacksonville', 'FL', '32201'),
(21, 'Steve', 'Clark', 'steve.clark@email.com', '555-0121', '124 Oak St', 'Columbus', 'OH', '43201'),
(22, 'Tina', 'Rodriguez', 'tina.rodriguez@email.com', '555-0122', '235 Pine Ln', 'Charlotte', 'NC', '28201'),
(24, 'Vera', 'Lee', 'vera.lee@email.com', '555-0124', '457 Cedar Ave', 'Detroit', 'MI', '48201'),
(25, 'Walter', 'Walker', 'walter.walker@email.com', '555-0125', '568 Birch Dr', 'El Paso', 'TX', '79901'),
(26, 'Xara', 'Hall', 'xara.hall@email.com', '555-0126', '679 Spruce St', 'Memphis', 'TN', '38101'),
(27, 'Yves', 'Allen', 'yves.allen@email.com', '555-0127', '780 Willow Ave', 'Denver', 'CO', '80203'),
(28, 'Zoe', 'Young', 'zoe.young@email.com', '555-0128', '891 Aspen Rd', 'Washington', 'DC', '20001'),
(29, 'Adam', 'Hernandez', 'adam.hernandez@email.com', '555-0129', '902 Maple Ct', 'Boston', 'MA', '02102'),
(30, 'Beth', 'King', 'beth.king@email.com', '555-0130', '113 Oak Pl', 'Seattle', 'WA', '98102'),
(31, 'Carl', 'Wright', 'carl.wright@email.com', '555-0131', '224 Pine Dr', 'Nashville', 'TN', '37201'),
(32, 'Dana', 'Lopez', 'dana.lopez@email.com', '555-0132', '335 Elm St', 'Baltimore', 'MD', '21201'),
(33, 'Eric', 'Hill', 'eric.hill@email.com', '555-0133', '446 Cedar Ln', 'Louisville', 'KY', '40201'),
(35, 'Gary', 'Green', 'gary.green@email.com', '555-0135', '668 Spruce Way', 'Oklahoma City', 'OK', '73101'),
(36, 'Hope', 'Adams', 'hope.adams@email.com', '555-0136', '779 Willow Dr', 'Milwaukee', 'WI', '53201'),
(37, 'Ivan', 'Baker', 'ivan.baker@email.com', '555-0137', '880 Aspen St', 'Albuquerque', 'NM', '87101'),
(38, 'Jade', 'Gonzalez', 'jade.gonzalez@email.com', '555-0138', '991 Maple Ave', 'Tucson', 'AZ', '85701'),
(39, 'Kyle', 'Nelson', 'kyle.nelson@email.com', '555-0139', '102 Oak Dr', 'Fresno', 'CA', '93701'),
(40, 'Luna', 'Carter', 'luna.carter@email.com', '555-0140', '213 Pine Rd', 'Sacramento', 'CA', '95801'),
(41, 'Mark', 'Mitchell', 'mark.mitchell@email.com', '555-0141', '324 Elm Ct', 'Long Beach', 'CA', '90801'),
(42, 'Nina', 'Perez', 'nina.perez@email.com', '555-0142', '435 Cedar Pl', 'Kansas City', 'MO', '64101'),
(43, 'Owen', 'Roberts', 'owen.roberts@email.com', '555-0143', '546 Birch St', 'Mesa', 'AZ', '85201'),
(44, 'Pam', 'Turner', 'pam.turner@email.com', '555-0144', '657 Spruce Ln', 'Virginia Beach', 'VA', '23451'),
(45, 'Quincy', 'Phillips', 'quincy.phillips@email.com', '555-0145', '768 Willow Way', 'Atlanta', 'GA', '30302'),
(46, 'Rita', 'Campbell', 'rita.campbell@email.com', '555-0146', '879 Aspen Dr', 'Colorado Springs', 'CO', '80901'),
(48, 'Tara', 'Evans', 'tara.evans@email.com', '555-0148', '191 Oak Ave', 'Raleigh', 'NC', '27601'),
(49, 'Uri', 'Edwards', 'uri.edwards@email.com', '555-0149', '292 Pine Rd', 'Miami', 'FL', '33102'),
(50, 'Val', 'Collins', 'val.collins@email.com', '555-0150', '393 Elm Dr', 'Minneapolis', 'MN', '55401'),
(51, 'Wade', 'Stewart', 'wade.stewart@email.com', '555-0151', '494 Cedar St', 'Tulsa', 'OK', '74101'),
(52, 'Xena', 'Sanchez', 'xena.sanchez@email.com', '555-0152', '595 Birch Ln', 'Cleveland', 'OH', '44101'),
(53, 'York', 'Morris', 'york.morris@email.com', '555-0153', '696 Spruce Ave', 'Wichita', 'KS', '67201'),
(54, 'Zara', 'Rogers', 'zara.rogers@email.com', '555-0154', '797 Willow Way', 'Arlington', 'TX', '76001'),
(55, 'Alex', 'Reed', 'alex.reed@email.com', '555-0155', '898 Aspen Ct', 'New Orleans', 'LA', '70112'),
(57, 'Chris', 'Morgan', 'chris.morgan@email.com', '555-0157', '100 Oak St', 'Anaheim', 'CA', '92801'),
(58, 'Dora', 'Bell', 'dora.bell@email.com', '555-0158', '201 Pine Dr', 'Tampa', 'FL', '33601'),
(59, 'Eli', 'Murphy', 'eli.murphy@email.com', '555-0159', '302 Elm Ave', 'Aurora', 'CO', '80010'),
(60, 'Fay', 'Bailey', 'fay.bailey@email.com', '555-0160', '403 Cedar Rd', 'Santa Ana', 'CA', '92701'),
(61, 'Gil', 'Rivera', 'gil.rivera@email.com', '555-0161', '504 Birch Way', 'St. Louis', 'MO', '63101'),
(62, 'Hana', 'Cooper', 'hana.cooper@email.com', '555-0162', '605 Spruce St', 'Riverside', 'CA', '92501'),
(63, 'Ike', 'Richardson', 'ike.richardson@email.com', '555-0163', '706 Willow Dr', 'Corpus Christi', 'TX', '78401'),
(64, 'Joy', 'Cox', 'joy.cox@email.com', '555-0164', '807 Aspen Ln', 'Lexington', 'KY', '40501'),
(65, 'Ken', 'Howard', 'ken.howard@email.com', '555-0165', '908 Maple Ave', 'Pittsburgh', 'PA', '15201'),
(66, 'Lea', 'Ward', 'lea.ward@email.com', '555-0166', '109 Oak Ct', 'Anchorage', 'AK', '99501'),
(67, 'Max', 'Torres', 'max.torres@email.com', '555-0167', '210 Pine Pl', 'Stockton', 'CA', '95201'),
(68, 'Noa', 'Peterson', 'noa.peterson@email.com', '555-0168', '311 Elm St', 'Cincinnati', 'OH', '45201'),
(69, 'Oz', 'Gray', 'oz.gray@email.com', '555-0169', '412 Cedar Dr', 'St. Paul', 'MN', '55101'),
(70, 'Pia', 'Ramirez', 'pia.ramirez@email.com', '555-0170', '513 Birch Rd', 'Toledo', 'OH', '43601'),
(71, 'Rex', 'James', 'rex.james@email.com', '555-0171', '614 Spruce Way', 'Newark', 'NJ', '07101'),
(72, 'Sue', 'Watson', 'sue.watson@email.com', '555-0172', '715 Willow St', 'Greensboro', 'NC', '27401'),
(73, 'Tim', 'Brooks', 'tim.brooks@email.com', '555-0173', '816 Aspen Ave', 'Plano', 'TX', '75023'),
(74, 'Una', 'Kelly', 'una.kelly@email.com', '555-0174', '917 Maple Dr', 'Henderson', 'NV', '89001'),
(75, 'Vic', 'Sanders', 'vic.sanders@email.com', '555-0175', '118 Oak Ln', 'Lincoln', 'NE', '68501'),
(76, 'Wes', 'Price', 'wes.price@email.com', '555-0176', '219 Pine Way', 'Buffalo', 'NY', '14201'),
(77, 'Xia', 'Bennett', 'xia.bennett@email.com', '555-0177', '320 Elm Ct', 'Jersey City', 'NJ', '07302'),
(79, 'Zed', 'Barnes', 'zed.barnes@email.com', '555-0179', '522 Birch St', 'Fort Wayne', 'IN', '46801'),
(80, 'Amy', 'Ross', 'amy.ross@email.com', '555-0180', '623 Spruce Dr', 'St. Petersburg', 'FL', '33701'),
(81, 'Ben', 'Henderson', 'ben.henderson@email.com', '555-0181', '724 Willow Rd', 'Laredo', 'TX', '78040'),
(82, 'Cam', 'Coleman', 'cam.coleman@email.com', '555-0182', '825 Aspen Way', 'Madison', 'WI', '53701'),
(83, 'Dee', 'Jenkins', 'dee.jenkins@email.com', '555-0183', '926 Maple St', 'Lubbock', 'TX', '79401'),
(84, 'Eve', 'Perry', 'eve.perry@email.com', '555-0184', '127 Oak Ave', 'Baton Rouge', 'LA', '70801'),
(85, 'Fox', 'Powell', 'fox.powell@email.com', '555-0185', '228 Pine Dr', 'Norfolk', 'VA', '23501'),
(86, 'Gus', 'Long', 'gus.long@email.com', '555-0186', '329 Elm Rd', 'Chesapeake', 'VA', '23320'),
(87, 'Hal', 'Patterson', 'hal.patterson@email.com', '555-0187', '430 Cedar St', 'Garland', 'TX', '75040'),
(88, 'Ivy', 'Hughes', 'ivy.hughes@email.com', '555-0188', '531 Birch Ln', 'Orlando', 'FL', '32801'),
(90, 'Kim', 'Washington', 'kim.washington@email.com', '555-0190', '733 Willow Way', 'Henderson', 'NV', '89002'),
(92, 'Mia', 'Simmons', 'mia.simmons@email.com', '555-0192', '935 Maple Ct', 'Hialeah', 'FL', '33010'),
(93, 'Ned', 'Foster', 'ned.foster@email.com', '555-0193', '136 Oak Pl', 'Irving', 'TX', '75061'),
(94, 'Ola', 'Gonzales', 'ola.gonzales@email.com', '555-0194', '237 Pine St', 'Fremont', 'CA', '94536'),
(95, 'Pat', 'Bryant', 'pat.bryant@email.com', '555-0195', '338 Elm Dr', 'Scottsdale', 'AZ', '85251'),
(96, 'Quin', 'Alexander', 'quin.alexander@email.com', '555-0196', '439 Cedar Ave', 'North Las Vegas', 'NV', '89030'),
(97, 'Ray', 'Russell', 'ray.russell@email.com', '555-0197', '540 Birch Rd', 'Boise', 'ID', '83701'),
(98, 'Sky', 'Griffin', 'sky.griffin@email.com', '555-0198', '641 Spruce Way', 'Birmingham', 'AL', '35201'),
(99, 'Ty', 'Diaz', 'ty.diaz@email.com', '555-0199', '742 Willow St', 'Richmond', 'VA', '23219'),
(100, 'Uma', 'Hayes', 'uma.hayes@email.com', '555-0200', '843 Aspen Ave', 'San Bernardino', 'CA', '92401');

-- Insert sample products with return tracking
INSERT IGNORE INTO products (product_name, category, price, description, stock_quantity, total_sold, total_returned, return_rate) VALUES
-- High-return electronics
('Samsung 65" QLED TV', 'Electronics', 1299.99, 'High-performance 4K Smart TV', 50, 120, 35, 29.17),
('Apple iPhone 15 Pro', 'Electronics', 999.99, 'Latest iPhone with advanced features', 100, 250, 45, 18.00),
('Sony PlayStation 5', 'Electronics', 499.99, 'Next-gen gaming console', 75, 180, 28, 15.56),
('MacBook Pro 14"', 'Electronics', 1999.99, 'Professional laptop for creators', 40, 95, 12, 12.63),
('Bose Headphones', 'Electronics', 299.99, 'Noise-canceling wireless headphones', 150, 320, 48, 15.00),

-- Medium-return items
('Nike Running Shoes', 'Clothing', 129.99, 'Professional running shoes', 200, 450, 68, 15.11),
('North Face Jacket', 'Clothing', 249.99, 'Waterproof winter jacket', 100, 220, 35, 15.91),
('KitchenAid Mixer', 'Home & Kitchen', 349.99, 'Stand mixer for baking', 80, 150, 18, 12.00),

-- Low-return items
('Organic Coffee Beans', 'Groceries', 15.99, '1lb premium coffee beans', 500, 1200, 24, 2.00),
('Notebook Set', 'Office Supplies', 12.99, 'Set of 3 premium notebooks', 300, 800, 16, 2.00);

-- Insert sample orders for high-risk customers
INSERT IGNORE INTO orders (customer_id, order_date, total_amount, status, has_return, return_count, shipping_address) VALUES
-- Customer 47 (Serial returner - 8 returns out of 19 purchases)
(47, '2024-01-15 10:30:00', 1299.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-02-20 14:15:00', 999.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-03-10 09:45:00', 499.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-04-05 16:20:00', 1299.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-05-12 11:00:00', 299.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-06-18 13:30:00', 1999.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-07-22 10:15:00', 999.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-08-30 15:45:00', 1299.99, 'completed', TRUE, 1, '980 Maple St, Omaha, NE 68101'),
(47, '2024-09-14 12:00:00', 129.99, 'completed', FALSE, 0, '980 Maple St, Omaha, NE 68101'),
(47, '2024-10-20 14:30:00', 249.99, 'completed', FALSE, 0, '980 Maple St, Omaha, NE 68101'),

-- Customer 23 (Return abuser - 12 returns out of 20 purchases)
(23, '2024-01-10 09:00:00', 1299.99, 'completed', TRUE, 1, '346 Elm Way, Fort Worth, TX 76101'),
(23, '2024-02-05 11:30:00', 999.99, 'completed', TRUE, 1, '346 Elm Way, Fort Worth, TX 76101'),
(23, '2024-03-15 14:00:00', 499.99, 'completed', TRUE, 1, '346 Elm Way, Fort Worth, TX 76101'),
(23, '2024-04-20 10:45:00', 299.99, 'completed', TRUE, 1, '346 Elm Way, Fort Worth, TX 76101'),
(23, '2024-05-25 13:15:00', 1299.99, 'completed', TRUE, 1, '346 Elm Way, Fort Worth, TX 76101'),

-- Customer 89 (VIP - only 2 returns out of 60 purchases)
(89, '2024-01-05 10:00:00', 1999.99, 'completed', FALSE, 0, '632 Spruce Ave, Chandler, AZ 85224'),
(89, '2024-02-10 11:00:00', 1299.99, 'completed', FALSE, 0, '632 Spruce Ave, Chandler, AZ 85224'),
(89, '2024-03-15 12:00:00', 999.99, 'completed', TRUE, 1, '632 Spruce Ave, Chandler, AZ 85224'),
(89, '2024-04-20 13:00:00', 499.99, 'completed', FALSE, 0, '632 Spruce Ave, Chandler, AZ 85224');

-- Insert order items
INSERT IGNORE INTO order_items (order_id, product_id, quantity, unit_price, total_price, is_returned) VALUES
-- Customer 47's orders (8 returns)
(1, 1, 1, 1299.99, 1299.99, TRUE),   -- Samsung TV - returned
(2, 2, 1, 999.99, 999.99, TRUE),     -- iPhone - returned
(3, 3, 1, 499.99, 499.99, TRUE),     -- PlayStation - returned
(4, 1, 1, 1299.99, 1299.99, TRUE),   -- Samsung TV - returned again
(5, 5, 1, 299.99, 299.99, TRUE),     -- Headphones - returned
(6, 4, 1, 1999.99, 1999.99, TRUE),   -- MacBook - returned
(7, 2, 1, 999.99, 999.99, TRUE),     -- iPhone - returned again
(8, 1, 1, 1299.99, 1299.99, TRUE),   -- Samsung TV - returned 3rd time!
(9, 6, 1, 129.99, 129.99, FALSE),    -- Shoes - kept
(10, 7, 1, 249.99, 249.99, FALSE);   -- Jacket - kept

-- Insert returns data for customer 47
INSERT IGNORE INTO returns (order_id, customer_id, product_id, return_date, return_reason, return_category, 
                            refund_amount, restocking_fee, return_status, days_since_purchase, product_condition) VALUES
(1, 47, 1, '2024-01-28 14:00:00', 'Changed mind', 'buyer_remorse', 1299.99, 194.99, 'completed', 13, 'opened'),
(2, 47, 2, '2024-03-05 10:30:00', 'Not as described', 'serial_returner', 999.99, 149.99, 'completed', 13, 'opened'),
(3, 47, 3, '2024-03-24 15:45:00', 'Defective', 'serial_returner', 499.99, 0.00, 'completed', 14, 'opened'),
(4, 47, 1, '2024-04-19 11:20:00', 'Changed mind', 'serial_returner', 1299.99, 194.99, 'completed', 14, 'opened'),
(5, 47, 5, '2024-05-26 13:00:00', 'Not satisfied', 'serial_returner', 299.99, 44.99, 'completed', 14, 'opened'),
(6, 47, 4, '2024-07-02 09:30:00', 'Too expensive', 'serial_returner', 1999.99, 299.99, 'completed', 14, 'opened'),
(7, 47, 2, '2024-08-13 16:15:00', 'Found better price', 'serial_returner', 999.99, 149.99, 'completed', 14, 'opened'),
(8, 47, 1, '2024-09-13 10:45:00', 'Changed mind', 'fraud', 1299.99, 194.99, 'completed', 14, 'opened');

-- Show summary statistics
-- SELECT 'Database Summary' as info;
SELECT 'customers' as table_name, COUNT(*) as row_count FROM customers
UNION ALL
SELECT 'orders' as table_name, COUNT(*) as row_count FROM orders
UNION ALL
SELECT 'products' as table_name, COUNT(*) as row_count FROM products
UNION ALL
SELECT 'order_items' as table_name, COUNT(*) as row_count FROM order_items
UNION ALL
SELECT 'returns' as table_name, COUNT(*) as row_count FROM returns;

-- Show high-risk customers
-- SELECT customer_id, first_name, last_name, loyalty_tier, total_purchases, total_returns, 
--        return_rate, fraud_risk_score, account_status
-- FROM customers
-- WHERE return_rate > 30.0
-- ORDER BY return_rate DESC;
