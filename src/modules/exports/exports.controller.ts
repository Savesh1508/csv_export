import { pipeline } from 'node:stream/promises';
import {
  Body,
  Controller,
  Get,
  HttpCode,
  HttpStatus,
  Logger,
  Param,
  Post,
  Res,
  ValidationPipe,
} from '@nestjs/common';
import type { Response } from 'express';
import { errorMessage } from '../../common/error-message.js';
import { CurrentUserId } from '../../common/decorators/current-user-id.decorator.js';
import { ParseUuidParamPipe } from '../../common/pipes/parse-uuid-param.pipe.js';
import { CreateExportDto } from './dto/create-export.dto.js';
import type { ExportCreatedResponseDto } from './dto/export-created-response.dto.js';
import type { ExportResponseDto } from './dto/export-response.dto.js';
import { ExportsService } from './exports.service.js';
import { IdempotencyKey } from './idempotency-key.decorator.js';

@Controller('exports')
export class ExportsController {
  private readonly logger = new Logger(ExportsController.name);

  constructor(private readonly exportsService: ExportsService) {}

  /** Creates an export request (or returns the one with the same key). */
  @Post()
  @HttpCode(HttpStatus.ACCEPTED)
  async create(
    @CurrentUserId() userId: string,
    @IdempotencyKey() idempotencyKey: string | null,
    @Body(
      new ValidationPipe({
        whitelist: true,
        forbidNonWhitelisted: true,
        forbidUnknownValues: true,
        transform: true,
      }),
    )
    dto: CreateExportDto,
  ): Promise<ExportCreatedResponseDto> {
    return this.exportsService.createExport(userId, idempotencyKey, dto);
  }

  /** Status and metadata of the user's export. */
  @Get(':id')
  async findOne(
    @CurrentUserId() userId: string,
    @Param('id', new ParseUuidParamPipe('id')) id: string,
  ): Promise<ExportResponseDto> {
    return this.exportsService.getExport(userId, id);
  }

  /**
   * Delivers the user's completed export as a CSV attachment: streamed by
   * the API, or (for a storage that serves files itself) a 302 redirect to
   * a short-lived URL of the storage.
   *
   * All checks (ownership, status, expiration, file present) happen in
   * openDownload, before any byte is sent; failures there are ordinary
   * error responses. After the headers are sent, a streamed file is piped with
   * stream.pipeline: backpressure from the client socket pauses file reads,
   * and a client disconnect or a read error destroys both streams (closing
   * the file). Such errors are only logged: a second response cannot be
   * sent, and the client sees a connection closed before Content-Length
   * bytes arrived.
   */
  @Get(':id/download')
  async download(
    @CurrentUserId() userId: string,
    @Param('id', new ParseUuidParamPipe('id')) id: string,
    @Res() response: Response,
  ): Promise<void> {
    const { file, filename } = await this.exportsService.openDownload(
      userId,
      id,
    );
    if (file.kind === 'redirect') {
      response
        .set({ 'Cache-Control': 'private, no-store' })
        .redirect(HttpStatus.FOUND, file.url);
      return;
    }
    response.status(HttpStatus.OK).set({
      'Content-Type': 'text/csv; charset=utf-8',
      'Content-Disposition': `attachment; filename="${filename}"`,
      'Content-Length': String(file.size),
      'Cache-Control': 'private, no-store',
      'X-Content-Type-Options': 'nosniff',
    });
    try {
      await pipeline(file.stream, response);
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code === 'ERR_STREAM_PREMATURE_CLOSE') {
        this.logger.warn(`Download of export ${id} aborted by the client.`);
      } else {
        this.logger.error(
          `Download of export ${id} failed after the response started: ` +
            errorMessage(error),
        );
      }
    }
  }
}
