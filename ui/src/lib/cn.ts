import { clsx, type ClassValue } from 'clsx'
import { twMerge } from 'tailwind-merge'

/** Joins class names; of two that set the same thing, the last one wins. */
export const cn = (...names: ClassValue[]) => twMerge(clsx(names))
