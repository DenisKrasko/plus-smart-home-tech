package ru.yandex.practicum.collector.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

	@ExceptionHandler(MethodArgumentNotValidException.class)
	public ResponseEntity<ErrorMessage> handleValidation(MethodArgumentNotValidException exception) {
		FieldError error = exception.getBindingResult().getFieldError();
		String message = error != null
				? error.getField() + ": " + error.getDefaultMessage()
				: "Ошибка валидации входных данных";

		return ResponseEntity.badRequest().body(new ErrorMessage(message));
	}

	@ExceptionHandler(HttpMessageNotReadableException.class)
	public ResponseEntity<ErrorMessage> handleNotReadable(HttpMessageNotReadableException exception) {
		return ResponseEntity.badRequest()
				.body(new ErrorMessage("Некорректный JSON или неизвестный тип события"));
	}
}
