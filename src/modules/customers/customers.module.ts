import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { CustomersRepository } from './customers.repository.js';
import { CustomersService } from './customers.service.js';
import { Customer } from './entities/customer.entity.js';

/** Customer data access for exports. No HTTP API by design. */
@Module({
  imports: [TypeOrmModule.forFeature([Customer])],
  providers: [CustomersRepository, CustomersService],
  exports: [CustomersService],
})
export class CustomersModule {}
