export function Page() {
  return (
    <div className="bg-[red] text-[White] shadow-[0_0_0_1px_black] [color:navy]">
      <svg aria-hidden="true" viewBox="0 0 10 10">
        <circle cx={5} cy={5} r={4} fill="red" stroke={"black"} />
        <stop stopColor="white" />
      </svg>
    </div>
  );
}
