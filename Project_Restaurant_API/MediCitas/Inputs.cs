using System.ComponentModel.DataAnnotations;

namespace Project_Restaurant_API.MediCitas;

public sealed record ClinicaInput
{
    [Required, StringLength(32, MinimumLength = 1)]
    public string Nombre { get; init; } = "";

    [Required, StringLength(32, MinimumLength = 1)]
    public string Identificador { get; init; } = "";

    [Required, StringLength(32, MinimumLength = 1)]
    public string ZonaHoraria { get; init; } = "";

    public Guid AdministradorIdentidad { get; init; }

    [Required, StringLength(128, MinimumLength = 1)]
    public string NombreAdministrador { get; init; } = "";

    [StringLength(32)]
    public string? CorreoAdministrador { get; init; }

    [StringLength(80)]
    public string? AdministradorNombreUsuario { get; init; }

    [StringLength(200)]
    public string? AdministradorPassword { get; init; }
}

public sealed record UsuarioInput
{
    public Guid Identidad { get; init; }

    [Required, StringLength(128, MinimumLength = 1)]
    public string Nombre { get; init; } = "";

    [Required, RegularExpression("^(clinic-admin|reception|professional)$")]
    public string Rol { get; init; } = "reception";

    public bool Activo { get; init; } = true;

    [StringLength(32)]
    public string? Correo { get; init; }

    [StringLength(80)]
    public string? NombreUsuario { get; init; }

    [StringLength(200)]
    public string? Password { get; init; }
}

public sealed record ServicioInput
{
    [Required, StringLength(16, MinimumLength = 1)]
    public string Nombre { get; init; } = "";

    [Range(5, 480)]
    public int DuracionMinutos { get; init; }

    [StringLength(32)]
    public string? Especialidad { get; init; }

    public int? IdEspecialidad { get; init; }

    public bool Activo { get; init; } = true;
}

public sealed record ProfesionalInput
{
    [Range(1, int.MaxValue)]
    public int UsuarioId { get; init; }

    [StringLength(128)]
    public string? Nombre { get; init; }

    [StringLength(32)]
    public string? Especialidad { get; init; }

    public int? IdEspecialidad { get; init; }

    public int[]? Servicios { get; init; }
}

public sealed record HorarioInput
{
    [Range(1, 7)]
    public int DiaSemana { get; init; }

    public TimeOnly Inicio { get; init; }

    public TimeOnly Fin { get; init; }
}

public sealed record BloqueoInput
{
    public DateTimeOffset Inicio { get; init; }

    public DateTimeOffset Fin { get; init; }

    [Required, StringLength(120, MinimumLength = 1)]
    public string Motivo { get; init; } = "";

    public int? ServicioId { get; init; }
}

public sealed record PacienteInput
{
    [Required, StringLength(16, MinimumLength = 1)]
    public string Identificacion { get; init; } = "";

    [Required, StringLength(32, MinimumLength = 1)]
    public string Nombre { get; init; } = "";

    public DateOnly FechaNacimiento { get; init; }

    [StringLength(120)]
    public string? Contacto { get; init; }

    [StringLength(20)]
    public string? Telefono { get; init; }

    [StringLength(32)]
    public string? Correo { get; init; }
}

public sealed record CitaInput
{
    [Range(1, int.MaxValue)]
    public int PacienteId { get; init; }

    [Range(1, int.MaxValue)]
    public int ProfesionalId { get; init; }

    [Range(1, int.MaxValue)]
    public int ServicioId { get; init; }

    public DateTimeOffset Inicio { get; init; }
}

public sealed record ReprogramarInput
{
    public int? ProfesionalId { get; init; }

    public int? ServicioId { get; init; }

    public DateTimeOffset Inicio { get; init; }
}

public sealed record MotivoInput
{
    [Required, StringLength(64, MinimumLength = 1)]
    public string Motivo { get; init; } = "";
}

public sealed record DesenlaceInput
{
    [Required, RegularExpression("^(atendida|ausente)$")]
    public string Estado { get; init; } = "";
}

public sealed record NotaInput
{
    [Required, StringLength(20000, MinimumLength = 1)]
    public string Contenido { get; init; } = "";
}
