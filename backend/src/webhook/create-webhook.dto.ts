import { IsNotEmpty, IsObject, IsString, MaxLength } from 'class-validator';

export class CreateWebhookDto {
  @IsString()
  @IsNotEmpty()
  @MaxLength(255)
  eventId!: string;

  @IsString()
  @IsNotEmpty()
  @MaxLength(255)
  type!: string;

  @IsObject()
  data!: Record<string, unknown>;
}
