import { Pipe, PipeTransform } from '@angular/core';
import { formatCnpj } from '../core/format';

@Pipe({ name: 'cnpj' })
export class CnpjPipe implements PipeTransform {
  transform(valor: string | null | undefined): string {
    return valor ? formatCnpj(valor) : '';
  }
}
