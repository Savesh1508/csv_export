import 'reflect-metadata';
import { Customer } from '../../modules/customers/entities/customer.entity.js';
import dataSource from '../data-source.js';

/**
 * Seeds a small, deterministic customer dataset for local development and
 * manual testing (`npm run seed:customers`).
 *
 * Re-running is safe: seed rows are recognised by their email address
 * (`seed.customer.NNN@example.com`), deleted and inserted again in one
 * transaction. Other customers are never touched.
 */

const SEED_EMAIL_PREFIX = 'seed.customer.';
const SEED_EMAIL_DOMAIN = '@example.com';
const GENERATED_CUSTOMERS = 60;

const COUNTRIES = [
  'Uzbekistan',
  'Kazakhstan',
  'Germany',
  'Poland',
  'United States',
];
const FIRST_NAMES = ['Aziz', 'Dilnoza', 'Timur', 'Anna', 'Lukas', 'Maria'];
const LAST_NAMES = ['Karimov', 'Usmanova', 'Nowak', 'Schmidt', 'Smith'];

const RANGE_START = Date.UTC(2025, 5, 1); // 2025-06-01T00:00:00Z
const RANGE_END = Date.UTC(2026, 11, 1); // 2026-12-01T00:00:00Z

/**
 * Uzbekistan customers exactly on the day boundaries of the example export
 * filters in PROJECT_PLAN.md (2026-01-01 .. 2026-11-05), to check that both
 * bounds are inclusive whole days.
 */
const BOUNDARY_CREATED_AT = [
  '2025-12-31T23:59:59.999Z', // just before createdAtFrom
  '2026-01-01T00:00:00.000Z', // first instant of createdAtFrom
  '2026-11-05T23:59:59.999Z', // last millisecond of createdAtTo
  '2026-11-06T00:00:00.000Z', // just after createdAtTo
];

type SeedCustomer = Omit<Customer, 'id'>;

function seedEmail(index: number): string {
  return `${SEED_EMAIL_PREFIX}${String(index).padStart(3, '0')}${SEED_EMAIL_DOMAIN}`;
}

function buildSeedCustomers(): SeedCustomer[] {
  const customers: SeedCustomer[] = [];
  const step = Math.floor((RANGE_END - RANGE_START) / GENERATED_CUSTOMERS);

  for (let i = 0; i < GENERATED_CUSTOMERS; i++) {
    const createdAt = new Date(RANGE_START + i * step);
    customers.push({
      firstName: FIRST_NAMES[i % FIRST_NAMES.length],
      lastName: LAST_NAMES[i % LAST_NAMES.length],
      email: seedEmail(customers.length + 1),
      country: COUNTRIES[i % COUNTRIES.length],
      createdAt,
      updatedAt: createdAt,
    });
  }

  for (const iso of BOUNDARY_CREATED_AT) {
    const createdAt = new Date(iso);
    customers.push({
      firstName: 'Boundary',
      lastName: 'Case',
      email: seedEmail(customers.length + 1),
      country: 'Uzbekistan',
      createdAt,
      updatedAt: createdAt,
    });
  }

  return customers;
}

async function seed(): Promise<void> {
  if (process.env.NODE_ENV === 'production') {
    throw new Error('Refusing to seed customers when NODE_ENV=production.');
  }

  await dataSource.initialize();
  try {
    const customers = buildSeedCustomers();
    await dataSource.transaction(async (manager) => {
      const deleted = await manager
        .createQueryBuilder()
        .delete()
        .from(Customer)
        .where('email LIKE :pattern', {
          pattern: `${SEED_EMAIL_PREFIX}%${SEED_EMAIL_DOMAIN}`,
        })
        .execute();
      await manager.insert(Customer, customers);
      console.log(
        `Seeded ${customers.length} customers (replaced ${deleted.affected ?? 0} existing seed rows).`,
      );
    });
  } finally {
    await dataSource.destroy();
  }
}

try {
  await seed();
} catch (error: unknown) {
  console.error('Customer seed failed:', error);
  process.exitCode = 1;
}
