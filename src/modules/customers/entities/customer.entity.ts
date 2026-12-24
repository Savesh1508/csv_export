import {
  Column,
  CreateDateColumn,
  Entity,
  Index,
  PrimaryGeneratedColumn,
  UpdateDateColumn,
} from 'typeorm';

/**
 * Indexes support the export query: optional country filter, optional
 * created_at range, keyset pagination ordered by (created_at, id).
 * - (country, created_at, id): country filter + date range + keyset order.
 * - (created_at, id): the same query without a country filter.
 * Each is a prefix-complete replacement for single-column indexes on
 * country or created_at, so those are intentionally not created.
 */
@Entity({ name: 'customers' })
@Index('IDX_customers_country_created_at_id', ['country', 'createdAt', 'id'])
@Index('IDX_customers_created_at_id', ['createdAt', 'id'])
export class Customer {
  @PrimaryGeneratedColumn('uuid', {
    primaryKeyConstraintName: 'PK_customers',
  })
  id: string;

  @Column({ name: 'first_name', type: 'varchar', length: 100 })
  firstName: string;

  @Column({ name: 'last_name', type: 'varchar', length: 100 })
  lastName: string;

  @Column({ type: 'varchar', length: 255 })
  email: string;

  @Column({ type: 'varchar', length: 100 })
  country: string;

  @CreateDateColumn({ name: 'created_at', type: 'timestamptz' })
  createdAt: Date;

  @UpdateDateColumn({ name: 'updated_at', type: 'timestamptz' })
  updatedAt: Date;
}
