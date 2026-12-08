import {
  IsIn,
  IsInt,
  IsNotEmpty,
  IsOptional,
  IsPositive,
  IsString,
  Length,
} from "class-validator";
import type { FailureSimulationMode } from "../../events/contracts";

export class CreatePaymentDto {
  @IsString()
  @IsNotEmpty()
  accountId!: string;

  @IsInt()
  @IsPositive()
  amount!: number;

  @IsString()
  @Length(3, 10)
  currency!: string;

  @IsOptional()
  @IsIn(["none", "transient", "permanent"])
  simulateFailure?: FailureSimulationMode;
}
