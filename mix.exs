defmodule ExIceberg.MixProject do
  use Mix.Project

  @version "0.4.0"
  @source_url "https://github.com/ndrluis/ex_iceberg"
  @description "ExIceberg is an Elixir library for interacting with Apache Iceberg."

  def project do
    [
      app: :ex_iceberg,
      name: "ExIceberg",
      version: @version,
      description: @description,
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      source_url: @source_url,
      docs: [main: "readme", extras: ["README.md", "CHANGELOG.md"], source_ref: "v#{@version}"],
      deps: deps(),
      aliases: aliases(),
      package: package()
    ]
  end

  def cli do
    [preferred_envs: ["test.integration": :test]]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  def aliases do
    [
      "test.integration": ["test --only integration"],
      "rust.lint": [
        "cmd cargo clippy --manifest-path=native/ex_iceberg/Cargo.toml -- -Dwarnings"
      ],
      "rust.fmt": ["cmd cargo fmt --manifest-path=native/ex_iceberg/Cargo.toml --all"],
      "rust.check": ["rust.fmt", "rust.lint"]
    ]
  end

  defp deps do
    [
      {:req, "~> 0.5", only: :test},
      {:jason, "~> 1.2"},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false},
      {:rustler, "~> 0.37", optional: true},
      {:rustler_precompiled, "~> 0.10.1"}
    ]
  end

  defp package do
    [
      files: [
        "lib",
        "native/ex_iceberg/.cargo/config.toml",
        "native/ex_iceberg/Cargo.toml",
        "native/ex_iceberg/Cargo.lock",
        "native/ex_iceberg/Cross.toml",
        "native/ex_iceberg/src",
        "checksum-Elixir.ExIceberg.Nif.exs",
        "mix.exs",
        "README.md",
        "CHANGELOG.md",
        "LICENSE"
      ],
      licenses: ["Apache-2.0"],
      links: %{"GitHub" => @source_url}
    ]
  end
end
